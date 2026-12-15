import { assert, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { ChildProcessSpawner } from "effect/process";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";

import * as Instructions from "./InstructionExecutionService.ts";

const requestId = "a".repeat(64);
const valid = { requestId, digest: "b".repeat(64), status: "succeeded" };
const caller = {
  environmentId: EnvironmentId.make("local"),
  projectId: ProjectId.make("project"),
  threadId: ThreadId.make("thread"),
  workspace: "/work",
};

it.effect.each([
  { name: "wrong request", body: { ...valid, requestId: "c".repeat(64) }, code: 0 },
  { name: "unexpected proof", body: { ...valid, proof: "private" }, code: 0 },
  { name: "failed process", body: valid, code: 1 },
  { name: "offline verification", body: { executionAuthorized: true }, code: 0 },
])("rejects a receiver result with $name without leaking or retrying", ({ body, code }) =>
  Effect.gen(function* () {
    let calls = 0;
    const spawner = Layer.mock(ChildProcessSpawner.ChildProcessSpawner)({
      spawn: () =>
        Effect.sync(() => {
          calls++;
          return ChildProcessSpawner.makeHandle({
            pid: ChildProcessSpawner.ProcessId(1),
            isRunning: Effect.succeed(false),
            kill: () => Effect.void,
            unref: Effect.succeed(Effect.void),
            stdin: Sink.drain,
            stderr: Stream.empty,
            all: Stream.empty,
            getInputFd: () => Sink.drain,
            getOutputFd: () => Stream.empty,
            stdout: Stream.make(new TextEncoder().encode(JSON.stringify(body))),
            exitCode: Effect.succeed(ChildProcessSpawner.ExitCode(code)),
          });
        }),
    });
    const error = yield* Instructions.InstructionExecutionService.pipe(
      Effect.flatMap((service) => service.receive(caller, requestId)),
      Effect.flip,
      Effect.provide(Instructions.layer.pipe(Layer.provide(spawner))),
    );
    assert.equal(error.code, "orchestration_error");
    assert.notInclude(error.message, "private");
    assert.equal(calls, 1);
  }),
);
