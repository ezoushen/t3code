import { assert, it } from "@effect/vitest";
import { EnvironmentId, ProjectId, ThreadId } from "@t3tools/contracts";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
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

const receiverHandle = (body: unknown, exitCode: Effect.Effect<ChildProcessSpawner.ExitCode>) =>
  ChildProcessSpawner.makeHandle({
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
    exitCode,
  });

it.effect("admits one receiver before spawn and releases its slot after exit", () =>
  Effect.gen(function* () {
    const started = yield* Deferred.make<void>();
    const finish = yield* Deferred.make<void>();
    let spawned = 0;
    let active = 0;
    let peak = 0;
    const spawner = Layer.mock(ChildProcessSpawner.ChildProcessSpawner)({
      spawn: () =>
        Effect.gen(function* () {
          const first = ++spawned === 1;
          peak = Math.max(peak, ++active);
          yield* Deferred.succeed(started, undefined);
          return receiverHandle(
            valid,
            Effect.gen(function* () {
              if (first) yield* Deferred.await(finish);
              active--;
              return ChildProcessSpawner.ExitCode(0);
            }),
          );
        }),
    });
    yield* Effect.gen(function* () {
      const service = yield* Instructions.InstructionExecutionService;
      const first = yield* service.receive(caller, requestId).pipe(Effect.forkChild);
      yield* Deferred.await(started);
      const contenders = yield* Effect.forEach(
        [requestId, requestId, requestId, requestId, requestId, requestId, "c".repeat(64)],
        (id) => service.receive(caller, id).pipe(Effect.exit),
        { concurrency: "unbounded" },
      );
      yield* Deferred.succeed(finish, undefined);
      assert.deepEqual(yield* Fiber.join(first), valid);
      assert.equal(peak, 1);
      assert.equal(spawned, 1);
      assert.isTrue(contenders.every((result) => result._tag === "Failure"));
      assert.deepEqual(yield* service.receive(caller, requestId), valid);
      assert.equal(spawned, 2);
    }).pipe(Effect.provide(Instructions.layer.pipe(Layer.provide(spawner))));
  }),
);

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
          return receiverHandle(body, Effect.succeed(ChildProcessSpawner.ExitCode(code)));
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
