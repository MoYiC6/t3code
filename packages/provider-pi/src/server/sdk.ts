// @effect-diagnostics nodeBuiltinImport:off - worker threads host the in-process Pi SDK session.
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import * as NodeWorkerThreads from "node:worker_threads";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Predicate from "effect/Predicate";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Cause from "effect/Cause";
import * as Context from "effect/Context";

import {
  PiRpcError,
  PiRpcTimeoutError,
  type PiConnectionOptions,
  type PiRpcConnection,
  type PiRpcRecord,
} from "./rpc.ts";
import {
  PI_SDK_WORKER_FATAL,
  PI_SDK_WORKER_SHUTDOWN,
  type PiSdkWorkerData,
} from "./sdkProtocol.ts";

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
// Disposal stops MCP clients and bash commands; a stuck extension still gets terminated.
const SHUTDOWN_GRACE = Duration.seconds(3);

const UnknownFromJsonString = Schema.fromJsonString(Schema.Unknown);
const decodeJson = Schema.decodeSync(UnknownFromJsonString);
const encodeJson = Schema.encodeSync(UnknownFromJsonString);

function piSdkWorkerUrl(): URL {
  // The server bundle emits the worker as its own entry beside the chunk that loads it.
  return import.meta.url.endsWith(".ts")
    ? new URL("./sdkWorker.ts", import.meta.url)
    : new URL("./pi-sdk-worker.mjs", import.meta.url);
}

/**
 * Routes Pi's records: responses settle their request by id, everything else is an event.
 * Shared by the SDK worker and tests' in-memory Pi so both follow the same request rules.
 */
export const makePiRecordChannel = Effect.fnUntraced(function* (
  post: (record: PiRpcRecord) => void,
) {
  const pendingRequests = new Map<string, Deferred.Deferred<unknown, PiRpcError>>();
  const events = yield* Queue.unbounded<PiRpcRecord, PiRpcError>();
  const transportDown = yield* Deferred.make<never, PiRpcError>();
  let nextRequestId = 0;

  const fail = (error: PiRpcError) => {
    if (!Deferred.doneUnsafe(transportDown, Exit.fail(error))) return;
    for (const [key, pending] of pendingRequests) {
      pendingRequests.delete(key);
      Deferred.doneUnsafe(pending, Exit.fail(error));
    }
    Queue.failCauseUnsafe(events, Cause.fail(error));
  };

  const route = (record: PiRpcRecord) => {
    if (record["type"] === "response" && typeof record["id"] === "string") {
      const pending = pendingRequests.get(record["id"]);
      if (pending !== undefined) {
        pendingRequests.delete(record["id"]);
        Deferred.doneUnsafe(
          pending,
          record["success"] === true
            ? Exit.succeed(record["data"])
            : Exit.fail(
                new PiRpcError({
                  operation: String(record["command"] ?? "request"),
                  detail: typeof record["error"] === "string" ? record["error"] : undefined,
                  ...(record["error"] === undefined ? {} : { cause: record["error"] }),
                }),
              ),
        );
        return;
      }
    }
    Queue.offerUnsafe(events, record);
  };

  const send = (record: PiRpcRecord): Effect.Effect<void, PiRpcError> =>
    Effect.suspend(() => {
      if (Deferred.isDoneUnsafe(transportDown)) return Deferred.await(transportDown);
      post(record);
      return Effect.void;
    });

  const request = Effect.fn("PiConnection.request")(function* (
    record: PiRpcRecord,
    timeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
  ): Effect.fn.Return<unknown, PiRpcError | PiRpcTimeoutError> {
    const id = `t3-${nextRequestId++}`;
    const deferred = yield* Deferred.make<unknown, PiRpcError>();
    pendingRequests.set(id, deferred);
    yield* send({ ...record, id }).pipe(
      Effect.tapError(() => Effect.sync(() => pendingRequests.delete(id))),
    );
    return yield* Effect.raceFirst(Deferred.await(deferred), Deferred.await(transportDown)).pipe(
      Effect.timeoutOrElse({
        duration: Duration.millis(timeoutMs),
        orElse: () =>
          Effect.fail(
            new PiRpcTimeoutError({
              operation: String(record["type"] ?? "request"),
              timeoutMs,
            }),
          ),
      }),
      Effect.onInterrupt(() => Effect.sync(() => pendingRequests.delete(id))),
      Effect.onError(() => Effect.sync(() => pendingRequests.delete(id))),
    );
  });

  return { send, request, events, route, fail };
});

/** Runs one Pi session through the SDK in a worker thread, speaking the same records as `pi --mode rpc`. */
const makePiSdkConnection = Effect.fnUntraced(function* (options: PiConnectionOptions) {
  const scope = yield* Effect.scope;
  const runFork = Effect.runForkWith(yield* Effect.context<never>());
  const workerData: PiSdkWorkerData = {
    args: options.args,
    cwd: options.cwd ?? process.cwd(),
  };
  const worker = yield* Effect.try({
    try: () =>
      new NodeWorkerThreads.Worker(piSdkWorkerUrl(), {
        name: "pi-sdk",
        workerData,
        // Each session keeps its own environment; extensions read Pi flags from argv.
        env: options.env,
        argv: [...options.args],
        stdout: true,
        stderr: true,
      }),
    catch: (cause) => new PiRpcError({ operation: "spawn", cause }),
  });

  const channel = yield* makePiRecordChannel((record) =>
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- Node workers do not accept a target origin.
    worker.postMessage(encodeJson(record)),
  );
  const exitDeferred = yield* Deferred.make<number, PiRpcError>();
  let fatalDetail: string | undefined;
  let workerError: unknown;
  let exited = false;

  worker.on("message", (message: unknown) => {
    if (typeof message !== "string") return;
    let record: unknown;
    try {
      record = decodeJson(message);
    } catch {
      return;
    }
    if (!Predicate.isObject(record)) return;
    if (record["type"] === PI_SDK_WORKER_FATAL) {
      fatalDetail = typeof record["message"] === "string" ? record["message"] : undefined;
      return;
    }
    channel.route(record as PiRpcRecord);
  });
  worker.on("error", (cause) => {
    workerError = cause;
  });
  worker.on("exit", (code) => {
    exited = true;
    Deferred.doneUnsafe(exitDeferred, Exit.succeed(code));
    channel.fail(
      new PiRpcError({
        operation: "read",
        detail: fatalDetail ?? `pi worker exited with code ${code}`,
        ...(workerError === undefined ? {} : { cause: workerError }),
      }),
    );
  });
  // Extensions may print; keep it out of the server's stdio and log only its size.
  for (const stream of [worker.stdout, worker.stderr]) {
    stream.setEncoding("utf8");
    stream.on("data", (chunk: string) => {
      if (chunk.trim().length > 0) {
        runFork(Effect.logDebug("pi worker output", { outputLength: chunk.length }));
      }
    });
  }

  const terminateWorker = Effect.gen(function* () {
    if (exited) return;
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- Node workers do not accept a target origin.
    worker.postMessage(encodeJson({ type: PI_SDK_WORKER_SHUTDOWN }));
    yield* Deferred.await(exitDeferred).pipe(Effect.timeoutOption(SHUTDOWN_GRACE), Effect.ignore);
    if (!exited) yield* Effect.promise(() => worker.terminate());
  });

  yield* Scope.addFinalizer(scope, terminateWorker.pipe(Effect.ignore, Effect.uninterruptible));

  return {
    send: channel.send,
    request: channel.request,
    events: channel.events,
    exited: Deferred.await(exitDeferred),
    terminate: Effect.sync(() =>
      channel.fail(new PiRpcError({ operation: "terminate", detail: "pi session was stopped" })),
    ).pipe(Effect.andThen(terminateWorker), Effect.ignore, Effect.uninterruptible),
  } satisfies PiRpcConnection;
});

/** Opens a Pi session. Factories read it once when built; tests replace it with an in-memory Pi. */
export const PiConnector = Context.Reference<
  (options: PiConnectionOptions) => Effect.Effect<PiRpcConnection, PiRpcError, Scope.Scope>
>("@t3tools/provider-pi/PiConnector", { defaultValue: () => makePiSdkConnection });

/** The pinned SDK version; read from its manifest because the exports map hides package.json. */
export const piSdkVersion = Effect.sync(() => {
  const entry = NodeURL.fileURLToPath(import.meta.resolve("@earendil-works/pi-coding-agent"));
  const manifestPath = NodePath.join(NodePath.dirname(entry), "..", "package.json");
  const manifest = decodeJson(NodeFS.readFileSync(manifestPath, "utf8"));
  return Predicate.hasProperty(manifest, "version") && Predicate.isString(manifest.version)
    ? manifest.version
    : "";
});
