"""Run with the protected receiver's isolated Python, outside any managed checkout."""
from contextlib import closing
import fcntl
import json
import re
import sys
import time

from instruction_adapter import connect, transition
from instruction_receiver import receive
from instruction_v2 import require


def dispatch(host, scope, rid):
    require(re.fullmatch('[0-9a-f]{64}', rid), 'invalid request')
    require(scope == host.scope, 'wrong caller')
    # All writers of this target use this lock, including writers outside T3.
    with host.target_lock.open('a') as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)

        def pairing():
            pins = host.pairing()
            require(pins['audience'] == host.audience, 'wrong audience')
            return pins

        def lookup():
            with closing(connect(host.ledger)) as db:
                row = db.execute('SELECT audience, digest, stage FROM claims WHERE rid=?', (rid,)).fetchone()
                if row is None:
                    return None
                require(row[0] == host.audience, 'wrong audience')
                stage = row[2]
                # A live executor holds this target lock through completion or rollback.
                if stage == 'executing':
                    transition(db, rid, int(time.time()), stage, 'recovery_required',
                               reason='abandoned_execution')
                    stage = 'recovery_required'
                result = dict(requestId=rid, digest=row[1], status=stage)
                audit = db.execute(
                    "SELECT details FROM audit WHERE rid=? AND event IN ('consumed','executing') "
                    "ORDER BY rowid LIMIT 1", (rid,)
                ).fetchone()
                if audit:
                    result['receiptId'] = json.loads(audit[0])['signedReceipt']['receipt']['receiptId']
                return result

        previous = lookup()
        if previous:
            return previous
        pairing()
        try:
            receive(rid, host.channel, host.ledger, pairing, host.current_plan, host.execute)
        except Exception:
            # A lost response may follow a durable claim. Never submit it again.
            if not (result := lookup()):
                raise
            return result
        return lookup()


if __name__ == '__main__':
    import t3_instruction_host

    _, environment, project, thread, workspace, request_id = sys.argv
    caller = dict(environmentId=environment, projectId=project, threadId=thread, workspace=workspace)
    print(json.dumps(dispatch(t3_instruction_host, caller, request_id)))
