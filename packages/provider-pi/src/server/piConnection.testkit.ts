import * as Cause from "effect/Cause";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";

import { PiRpcError, type PiConnectionOptions, type PiRpcRecord } from "./rpc.ts";
import { makePiRecordChannel, PiConnector, piSdkVersion } from "./sdk.ts";

export { PiConnector, piSdkVersion };
export type { PiConnectionOptions, PiRpcConnection, PiRpcError, PiRpcRecord } from "./rpc.ts";

/**
 * An in-memory Pi behind the real request routing. `receive` sees each record T3 sends,
 * in order; records offered to `output` reach T3, and ending `output` is Pi exiting.
 */
export const makeFakePiConnection = Effect.fnUntraced(function* (input: {
  readonly receive: (record: PiRpcRecord) => Effect.Effect<void>;
  readonly output: Queue.Dequeue<PiRpcRecord, Cause.Done>;
  readonly exitCode?: number;
}) {
  const inbound = yield* Queue.unbounded<PiRpcRecord>();
  const channel = yield* makePiRecordChannel((record) => Queue.offerUnsafe(inbound, record));
  const exited = yield* Deferred.make<number, PiRpcError>();
  const exit = (operation: "read" | "terminate", detail: string) =>
    Effect.sync(() => channel.fail(new PiRpcError({ operation, detail }))).pipe(
      Effect.andThen(Deferred.succeed(exited, input.exitCode ?? 0)),
    );
  yield* Stream.fromQueue(inbound).pipe(Stream.runForEach(input.receive), Effect.forkScoped);
  yield* Stream.fromQueue(input.output).pipe(
    Stream.runForEach((record) => Effect.sync(() => channel.route(record))),
    Effect.andThen(exit("read", "pi process closed stdout")),
    Effect.forkScoped,
  );
  return {
    send: channel.send,
    request: channel.request,
    events: channel.events,
    exited: Deferred.await(exited),
    terminate: exit("terminate", "pi session was stopped"),
  };
});

/** Provides a `PiConnector` that records each launch and opens `connect`'s fake Pi. */
export const fakePiConnector =
  (
    connect: (
      options: PiConnectionOptions,
    ) => ReturnType<typeof makeFakePiConnection> | Effect.Effect<never, PiRpcError>,
  ) =>
  <A, E, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.provideService(effect, PiConnector, connect);
