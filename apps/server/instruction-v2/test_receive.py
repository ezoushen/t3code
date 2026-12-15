"""Run with the pinned zloop adapter's tests and scripts on the import path."""
from concurrent.futures import ThreadPoolExecutor
import fcntl
import multiprocessing
import os
from types import SimpleNamespace
import unittest

from cryptography.exceptions import InvalidSignature
from webauthn.helpers.exceptions import WebAuthnException

import test_instruction_adapter as fixtures
from receive import dispatch


def crash_in_executor(ledger, target_lock, ready):
    case = Receiver()
    case.setUp()
    case.doCleanups()  # Only the parent-owned ledger survives the simulated crash.
    case.host.ledger = ledger
    case.host.target_lock = target_lock

    def execute(params):
        ready.send('executing')
        ready.recv()
        os._exit(17)

    case.host.execute = execute
    dispatch(case.host, case.scope, case.rid)


class Receiver(unittest.TestCase):
    def setUp(self):
        t = self.t = fixtures.Adapter()
        t.setUp()
        self.addCleanup(t.doCleanups)
        self.rid = t.ctx['requestId']
        self.scope = dict(environmentId='local', projectId='project', threadId='thread', workspace='/work')

        def channel(rid, op, body=None):
            self.assertEqual(rid, self.rid)
            if op == 'proof':
                return fixtures.pack(t.env)
            if op == 'consume':
                return t.consume(body)
            self.assertEqual(op, 'outcome')
            return fixtures.pack(dict(status=body['status']))

        self.host = SimpleNamespace(
            scope=self.scope, audience=t.pins['audience'], ledger=t.db, target_lock=t.root / 'target.lock',
            pairing=lambda: t.pins, current_plan=lambda: t.plan, channel=channel,
            execute=lambda params: t.calls.append('execute') or True,
        )

    def test_race_and_restart(self):
        with ThreadPoolExecutor(8) as pool:
            results = list(pool.map(lambda _: dispatch(self.host, self.scope, self.rid), range(8)))
        self.assertEqual(results, [dict(requestId=self.rid, digest=self.t.item['digest'],
                                        status='succeeded', receiptId='ef' * 32)] * 8)
        self.host.channel = None
        self.assertEqual(dispatch(SimpleNamespace(**vars(self.host)), self.scope, self.rid), results[0])
        self.assertEqual(self.t.calls, ['consume', 'execute'])

    def test_executor_exit_requires_recovery_without_replay(self):
        ctx = multiprocessing.get_context('spawn')
        parent, child = ctx.Pipe()
        with parent, child:
            process = ctx.Process(target=crash_in_executor, args=(self.t.db, self.host.target_lock, child))
            process.start()
            try:
                self.assertTrue(parent.poll(10))
                self.assertEqual(parent.recv(), 'executing')
                with self.host.target_lock.open('a') as lock, self.assertRaises(BlockingIOError):
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.assertEqual(self.t.stages()[-1], 'executing')
            finally:
                parent.send('exit')
                process.join(10)
            self.assertEqual(process.exitcode, 17)

        self.host.channel = None
        for _ in range(2):
            result = dispatch(self.host, self.scope, self.rid)
            self.assertEqual(result['status'], 'recovery_required')
            self.assertEqual(result['receiptId'], 'ef' * 32)
        self.assertEqual(self.t.stages()[-2:], ['executing', 'recovery_required'])
        self.assertEqual(self.t.calls, [])

    def test_disconnect(self):
        def disconnect(rid, op, body=None):
            if op == 'proof':
                return fixtures.pack(self.t.env)
            self.t.consume(body)
            raise ConnectionError()

        self.host.channel = disconnect
        for _ in range(2):
            self.assertEqual(dispatch(self.host, self.scope, self.rid)['status'], 'uncertain')
        self.assertEqual(self.t.calls, ['consume'])

    def test_outcome_lost_after_execution(self):
        call = self.host.channel

        def lost(rid, op, body=None):
            if op == 'outcome':
                raise ConnectionError()
            return call(rid, op, body)

        self.host.channel = lost
        first = dispatch(self.host, self.scope, self.rid)
        self.assertEqual(first['status'], 'succeeded')
        self.host.channel = None
        self.assertEqual(dispatch(self.host, self.scope, self.rid), first)
        self.assertEqual(self.t.calls, ['consume', 'execute'])

    def test_wrong_audience_and_expiry(self):
        t = self.t
        self.host.audience = t.pins['audience'] + '-other'
        with self.assertRaises(ValueError):
            dispatch(self.host, self.scope, self.rid)
        self.host.audience = t.pins['audience']
        t.item.update(issuedAt=t.now - 301, expiresAt=t.now - 1)
        t.now -= 2
        t.env = t.sign()
        with self.assertRaises(ValueError):
            dispatch(self.host, self.scope, self.rid)
        self.assertEqual(t.calls, [])

    def test_policy_change_after_consume(self):
        call = self.host.channel

        def changed(rid, op, body=None):
            result = call(rid, op, body)
            if op == 'consume':
                self.t.plan['text'] = 'changed'
            return result

        self.host.channel = changed
        result = dispatch(self.host, self.scope, self.rid)
        self.assertIn(result['status'], ('uncertain', 'refused'))
        self.assertEqual(dispatch(self.host, self.scope, self.rid), result)
        self.assertEqual(self.t.calls, ['consume'])

    def test_denials(self):
        for key in self.scope:
            with self.assertRaises(ValueError):
                dispatch(self.host, dict(self.scope, **{key: 'other'}), self.rid)
        t = self.t
        for invalid in [t.sign(flags=1), t.sign(rp='wrong'), t.sign(origin='https://wrong'),
                        dict(t.env, seal='AA'), dict(t.env, instruction=dict(t.item, text='changed'))]:
            t.env = invalid
            with self.assertRaises((ValueError, InvalidSignature, WebAuthnException)):
                dispatch(self.host, self.scope, self.rid)
        t.env = t.sign()
        t.plan['text'] = 'different plan'
        with self.assertRaises(ValueError):
            dispatch(self.host, self.scope, self.rid)
        self.assertEqual(t.calls, [])
        self.assertNotIn('uncertain', t.stages())


if __name__ == '__main__':
    unittest.main()
