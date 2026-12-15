import {
  type EnvironmentId,
  OrchestratorMcpFailure,
  OrchestratorMcpInstructionResult,
  type ProjectId,
  type ThreadId,
} from "@t3tools/contracts";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as Stream from "effect/Stream";
import * as Schema from "effect/Schema";

export class InstructionExecutionService extends Context.Service<
  InstructionExecutionService,
  {
    readonly receive: (
      scope: {
        readonly environmentId: EnvironmentId;
        readonly projectId: ProjectId;
        readonly threadId: ThreadId;
        readonly workspace: string;
      },
      requestId: string,
    ) => Effect.Effect<OrchestratorMcpInstructionResult, OrchestratorMcpFailure>;
  }
>()("t3/orchestration-v2/InstructionExecutionService") {}

const decode = Schema.decodeUnknownEffect(Schema.fromJsonString(OrchestratorMcpInstructionResult), {
  onExcessProperty: "error",
});
const unavailable = () =>
  new OrchestratorMcpFailure({
    code: "orchestration_error",
    message: "Instruction denied or local receiver unavailable. Do not retry automatically.",
  });

// Provisioned independently of the plugin. No workspace scripts, shell or inherited environment.
export const enabled = Config.Boolean("T3CODE_INSTRUCTION_RECEIVER").pipe(
  Effect.orElseSucceed(() => false),
);
const root = "/etc/t3code/instruction-v2";
const make = Effect.gen(function* () {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const admission = yield* Semaphore.make(1);
  return InstructionExecutionService.of({
    receive: Effect.fn("InstructionExecutionService.receive")(function* (scope, requestId) {
      const command = ChildProcess.make(
        root + "/venv/bin/python",
        [
          "-I",
          "-B",
          root + "/receive.py",
          scope.environmentId,
          scope.projectId,
          scope.threadId,
          scope.workspace,
          requestId,
        ],
        { cwd: root, env: {}, extendEnv: false, stdin: "ignore", stderr: "ignore" },
      );
      // A transport disconnect must not kill a receiver halfway through a rollback.
      const completed = yield* spawner.spawn(command).pipe(
        Effect.flatMap((child) =>
          Effect.all([child.stdout.pipe(Stream.decodeText(), Stream.mkString), child.exitCode], {
            concurrency: "unbounded",
          }),
        ),
        Effect.scoped,
        Effect.uninterruptible,
        admission.withPermitsIfAvailable(1),
        Effect.mapError(unavailable),
      );
      if (Option.isNone(completed)) return yield* unavailable();
      const [stdout, code] = completed.value;
      if (code !== 0) return yield* unavailable();
      const result = yield* decode(stdout).pipe(Effect.mapError(unavailable));
      if (result.requestId !== requestId) return yield* unavailable();
      return result;
    }),
  });
});
export const layer = Layer.effect(InstructionExecutionService, make);
