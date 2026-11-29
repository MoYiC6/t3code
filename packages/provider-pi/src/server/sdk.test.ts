// @effect-diagnostics nodeBuiltinImport:off - the test serves a fake model endpoint and an isolated Pi agent dir.
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";

import { piRecordField, piRecordString, type PiRpcConnection } from "./rpc.ts";
import { makePiConnection, piSdkVersion } from "./sdk.ts";

const REPLY = "你好";
const encodeJson = Schema.encodeSync(Schema.fromJsonString(Schema.Unknown));

const chunk = (delta: Record<string, unknown>, finishReason: string | null = null) =>
  `data: ${encodeJson({
    id: "fake",
    object: "chat.completion.chunk",
    created: 0,
    model: "fake-model",
    choices: [{ index: 0, delta, finish_reason: finishReason }],
  })}\n\n`;

/** An OpenAI-compatible endpoint that streams one fixed reply. */
const fakeModelServer = Effect.acquireRelease(
  Effect.callback<NodeHttp.Server>((resume) => {
    const server = NodeHttp.createServer((request, response) => {
      request.resume();
      request.on("end", () => {
        response.writeHead(200, { "content-type": "text/event-stream" });
        response.write(chunk({ role: "assistant", content: REPLY }));
        response.write(chunk({}, "stop"));
        response.end("data: [DONE]\n\n");
      });
    });
    server.listen(0, "127.0.0.1", () => resume(Effect.succeed(server)));
  }),
  (server) =>
    Effect.callback<void>((resume) => {
      server.close(() => resume(Effect.void));
    }),
);

const tempDir = Effect.acquireRelease(
  Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "pi-sdk-test-"))),
  (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
);

/** An agent dir with only the fake model, so the user's ~/.pi/agent never leaks in. */
const isolatedPi = (withModel: boolean) =>
  Effect.gen(function* () {
    const agentDir = yield* tempDir;
    const cwd = yield* tempDir;
    if (withModel) {
      const server = yield* fakeModelServer;
      const address = server.address();
      assert.ok(address !== null && typeof address === "object");
      NodeFS.writeFileSync(
        NodePath.join(agentDir, "models.json"),
        encodeJson({
          providers: {
            fake: {
              baseUrl: `http://127.0.0.1:${address.port}/v1`,
              api: "openai-completions",
              apiKey: "fake",
              models: [{ id: "fake-model" }],
            },
          },
        }),
      );
    }
    return {
      command: "pi",
      args: ["--mode", "rpc", "--no-session", "--offline", "--no-extensions"],
      cwd,
      env: { ...process.env, PI_CODING_AGENT_DIR: agentDir },
    };
  });

const takeUntil = (events: PiRpcConnection["events"], type: string) =>
  Effect.gen(function* () {
    const seen: Array<string> = [];
    while (true) {
      const event = yield* Queue.take(events);
      const eventType = piRecordString(event, "type") ?? "";
      seen.push(eventType);
      if (eventType === type) return seen;
    }
  });

describe("makePiConnection over the SDK worker", () => {
  it.live("runs a prompt to completion and answers queries", () =>
    Effect.gen(function* () {
      const connection = yield* makePiConnection(yield* isolatedPi(true));

      const state = yield* connection.request({ type: "get_state" });
      assert.strictEqual(piRecordString(piRecordField(state, "model"), "id"), "fake-model");

      const ack = yield* connection.request({ type: "prompt", message: "hi" });
      assert.strictEqual(piRecordString(ack, "disposition"), "started");
      const seen = yield* takeUntil(connection.events, "agent_end");
      assert.include(seen, "message_update");

      const text = yield* connection.request({ type: "get_last_assistant_text" });
      assert.strictEqual(piRecordString(text, "text"), REPLY);

      const unknown = yield* connection.request({ type: "no_such_command" }).pipe(Effect.result);
      assert.ok(Result.isFailure(unknown));
      assert.include(unknown.failure.message, "no_such_command");

      yield* connection.terminate;
      assert.strictEqual(yield* connection.exited, 0);
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.live("starts without a model and rejects prompts, as pi --mode rpc does", () =>
    Effect.gen(function* () {
      const connection = yield* makePiConnection(yield* isolatedPi(false));
      const state = yield* connection.request({ type: "get_state" });
      assert.strictEqual(piRecordString(piRecordField(state, "model"), "id"), "unknown");
      const prompt = yield* connection
        .request({ type: "prompt", message: "hi" })
        .pipe(Effect.result);
      assert.ok(Result.isFailure(prompt));
      assert.include(prompt.failure.message, "No API key");
    }).pipe(Effect.scoped, Effect.provide(NodeServices.layer)),
  );

  it.effect("reports the bundled SDK version", () =>
    Effect.gen(function* () {
      assert.match(yield* piSdkVersion, /^\d+\.\d+\.\d+/);
    }),
  );
});
