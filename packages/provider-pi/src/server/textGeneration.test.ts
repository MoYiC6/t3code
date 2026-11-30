import { assert, it } from "@effect/vitest";
import { ProviderInstanceId } from "@t3tools/contracts";
import { createModelSelection } from "@t3tools/shared/model";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";

import { fakePiConnector, makeFakePiConnection } from "./piConnection.testkit.ts";
import type { PiRpcRecord } from "./rpc.ts";
import { piSdkVersion } from "./sdk.ts";
import { makePiTextGeneration } from "./textGeneration.ts";

const makeFakePi = (
  reply: string,
  setModelError?: string,
  turnEvents: ReadonlyArray<Record<string, unknown>> = [],
  models?: ReadonlyArray<Record<string, unknown>>,
  thinkingError?: string,
) => {
  const received: Array<PiRpcRecord> = [];
  const launches: Array<ReadonlyArray<string>> = [];
  const connector = fakePiConnector(({ args }) =>
    Effect.gen(function* () {
      launches.push(args);
      const output = yield* Queue.unbounded<PiRpcRecord, Cause.Done>();
      const emit = (record: PiRpcRecord) => Queue.offer(output, record);
      return yield* makeFakePiConnection({
        output,
        receive: (record) =>
          Effect.gen(function* () {
            received.push(record);
            const response = { type: "response", id: record["id"], command: record["type"] };
            if (record["type"] === "prompt") {
              yield* emit({ ...response, success: true });
              for (const event of turnEvents) yield* emit(event);
              yield* emit({ type: "agent_settled" });
            } else if (record["type"] === "get_last_assistant_text") {
              yield* emit({ ...response, success: true, data: { text: reply } });
            } else if (record["type"] === "get_available_models" && models !== undefined) {
              yield* emit({ ...response, success: true, data: { models } });
            } else if (record["type"] === "set_model" && setModelError !== undefined) {
              yield* emit({ ...response, success: false, error: setModelError });
            } else if (record["type"] === "set_thinking_level" && thinkingError !== undefined) {
              yield* emit({ ...response, success: false, error: thinkingError });
            } else {
              yield* emit({ ...response, success: true });
            }
          }),
      });
    }),
  );
  return { connector, received, launches };
};

it.effect("runs Pi offline, since the process is stopped as soon as it answers", () =>
  Effect.gen(function* () {
    const pi = makeFakePi(JSON.stringify({ subject: "Update README", body: "" }));
    const textGeneration = yield* makePiTextGeneration(
      { enabled: true, binaryPath: "pi", launchArgs: "", customModels: [] },
      {},
    ).pipe(pi.connector);

    const result = yield* textGeneration.generateCommitMessage({
      cwd: process.cwd(),
      branch: "main",
      stagedSummary: "M README.md",
      stagedPatch: "diff --git a/README.md b/README.md",
      modelSelection: createModelSelection(ProviderInstanceId.make("pi"), "default"),
    });

    assert.equal(result.subject, "Update README");
    assert.deepEqual(
      pi.launches.map((args) => args.filter((arg) => arg === "--offline")),
      [["--offline"]],
    );
  }),
);

it.effect("names the model and the disabled extensions when Pi cannot load it", () =>
  Effect.gen(function* () {
    const pi = makeFakePi("", "Model not found: demo/demo-model");
    const textGeneration = yield* makePiTextGeneration(
      { enabled: true, binaryPath: "pi", launchArgs: "", customModels: [] },
      {},
    ).pipe(pi.connector);

    const error = yield* textGeneration
      .generateCommitMessage({
        cwd: process.cwd(),
        branch: "main",
        stagedSummary: "M README.md",
        stagedPatch: "diff --git a/README.md b/README.md",
        modelSelection: createModelSelection(ProviderInstanceId.make("pi"), "demo/demo-model"),
      })
      .pipe(Effect.flip);

    assert.equal(error._tag, "TextGenerationError");
    assert.include(error.detail, "Pi rejected model 'demo/demo-model'");
    assert.include(error.detail, "Model not found: demo/demo-model");
    assert.include(error.detail, "--no-extensions");
    assert.isUndefined(pi.received.find((record) => record["type"] === "prompt"));
  }),
);

it.effect("selects the provider and id Pi reported when the provider contains a slash", () =>
  Effect.gen(function* () {
    const provider = "llama-server=http://127.0.0.1:8080";
    const pi = makeFakePi(
      JSON.stringify({ subject: "Update README", body: "" }),
      undefined,
      [],
      [{ provider, id: "qwen3" }],
    );
    const textGeneration = yield* makePiTextGeneration(
      { enabled: true, binaryPath: "pi", launchArgs: "", customModels: [] },
      {},
    ).pipe(pi.connector);

    yield* textGeneration.generateCommitMessage({
      cwd: process.cwd(),
      branch: "main",
      stagedSummary: "M README.md",
      stagedPatch: "diff --git a/README.md b/README.md",
      modelSelection: createModelSelection(ProviderInstanceId.make("pi"), `${provider}/qwen3`),
    });

    const setModel = pi.received.find((record) => record["type"] === "set_model");
    assert.deepEqual(
      { provider: setModel?.["provider"], modelId: setModel?.["modelId"] },
      { provider, modelId: "qwen3" },
    );
  }),
);

const failedTurnWith = (errorMessage: string) => ({
  type: "message_end",
  message: { role: "assistant", stopReason: "error", errorMessage },
});

const failedTurn = failedTurnWith(
  '401: {"error":{"message":"Incorrect API key provided: sk-test-SECRET123"}}',
);

const generateCommitMessage = (turnEvents: ReadonlyArray<Record<string, unknown>>, reply = "") =>
  Effect.gen(function* () {
    const pi = makeFakePi(reply, undefined, turnEvents);
    const textGeneration = yield* makePiTextGeneration(
      { enabled: true, binaryPath: "pi", launchArgs: "", customModels: [] },
      {},
    ).pipe(pi.connector);
    return yield* textGeneration.generateCommitMessage({
      cwd: process.cwd(),
      branch: "main",
      stagedSummary: "M README.md",
      stagedPatch: "diff --git a/README.md b/README.md",
      modelSelection: createModelSelection(ProviderInstanceId.make("pi"), "default"),
    });
  });

it.effect("reports Pi's turn error when the reply is empty", () =>
  Effect.gen(function* () {
    const error = yield* generateCommitMessage([failedTurn]).pipe(Effect.flip);

    assert.equal(error._tag, "TextGenerationError");
    assert.equal(error.detail, "Pi could not generate text: the model provider returned HTTP 401.");
  }),
);

it.effect("reports a provider failure when Pi has already streamed valid commit text", () =>
  Effect.gen(function* () {
    const reply = JSON.stringify({ subject: "Update README", body: "" });
    const result = yield* generateCommitMessage(
      [
        {
          type: "message_end",
          message: {
            role: "assistant",
            content: [{ type: "text", text: reply }],
            stopReason: "error",
            errorMessage: "Stream ended without finish_reason",
          },
        },
      ],
      reply,
    ).pipe(Effect.result);

    assert.equal(result._tag, "Failure");
    if (result._tag === "Failure") {
      assert.equal(
        result.failure.detail,
        "Pi could not generate text: the model provider reported an error.",
      );
    }
  }),
);

it.effect("keeps Pi's raw error text out of the error", () =>
  Effect.gen(function* () {
    const error = yield* generateCommitMessage([
      failedTurnWith("Invalid API key sk-test-SECRET123"),
    ]).pipe(Effect.flip);

    assert.equal(error.detail, "Pi could not generate text: the model provider reported an error.");
    assert.notInclude(error.message, "SECRET123");
  }),
);

it.effect("keeps the reply when Pi answers after a failed attempt", () =>
  Effect.gen(function* () {
    const result = yield* generateCommitMessage(
      [failedTurn, { type: "message_end", message: { role: "assistant", stopReason: "stop" } }],
      JSON.stringify({ subject: "Update README", body: "" }),
    );

    assert.equal(result.subject, "Update README");
  }),
);

it.effect("drops an earlier error once a later attempt succeeds", () =>
  Effect.gen(function* () {
    const error = yield* generateCommitMessage([
      failedTurn,
      { type: "message_end", message: { role: "assistant", stopReason: "stop" } },
    ]).pipe(Effect.flip);

    assert.equal(error.detail, "Pi returned empty output.");
  }),
);

it.effect.each([
  { model: "demo/demo-model", thinking: "off", expected: "off", broken: false },
  { model: "demo/demo-model", thinking: "max", expected: "max", broken: false },
  { model: "demo/demo-model", thinking: "invalid", expected: undefined, broken: false },
  { model: "demo/demo-model", thinking: undefined, expected: undefined, broken: false },
  { model: "default", thinking: "off", expected: "off", broken: false },
  { model: "demo/demo-model", thinking: "low", expected: undefined, broken: true },
])(
  "handles thinking=$thinking for $model (broken Pi: $broken)",
  ({ model, thinking, expected, broken }) =>
    Effect.gen(function* () {
      const pi = makeFakePi(JSON.stringify({ subject: "Update README", body: "" }), undefined);
      const textGeneration = yield* makePiTextGeneration(
        { enabled: true, binaryPath: "pi", launchArgs: "", customModels: [] },
        {},
        () =>
          Effect.succeed(
            broken
              ? {
                  status: "broken" as const,
                  message: null,
                  recommendedVersion: null,
                  recommendedRange: ">=1.0.0",
                }
              : undefined,
          ),
      ).pipe(pi.connector);

      const generation = textGeneration.generateCommitMessage({
        cwd: process.cwd(),
        branch: "main",
        stagedSummary: "M README.md",
        stagedPatch: "diff --git a/README.md b/README.md",
        modelSelection: createModelSelection(
          ProviderInstanceId.make("pi"),
          model,
          thinking === undefined ? [] : [{ id: "thinking", value: thinking }],
        ),
      });
      if (broken) {
        const error = yield* generation.pipe(Effect.flip);
        assert.include(error.detail, `Pi ${yield* piSdkVersion} does not work`);
        assert.deepEqual(pi.received, []);
        return;
      }
      const result = yield* generation;

      assert.equal(result.subject, "Update README");
      assert.deepEqual(
        pi.received.map((record) => record["type"]),
        [
          ...(model === "default" ? [] : ["get_available_models", "set_model"]),
          ...(expected === undefined ? [] : ["set_thinking_level"]),
          "prompt",
          "get_last_assistant_text",
        ],
      );
      assert.equal(
        pi.received.find((record) => record["type"] === "set_thinking_level")?.["level"],
        expected,
      );
    }),
);

it.effect("generates at Pi's default level when Pi rejects the saved thinking level", () =>
  Effect.gen(function* () {
    const pi = makeFakePi(
      JSON.stringify({ subject: "Update README", body: "" }),
      undefined,
      [],
      undefined,
      'Thinking level "max" is not supported by demo/demo-model',
    );
    const textGeneration = yield* makePiTextGeneration(
      { enabled: true, binaryPath: "pi", launchArgs: "", customModels: [] },
      {},
    ).pipe(pi.connector);

    const result = yield* textGeneration.generateCommitMessage({
      cwd: process.cwd(),
      branch: "main",
      stagedSummary: "M README.md",
      stagedPatch: "diff --git a/README.md b/README.md",
      modelSelection: createModelSelection(ProviderInstanceId.make("pi"), "demo/demo-model", [
        { id: "thinking", value: "max" },
      ]),
    });

    assert.equal(result.subject, "Update README");
    assert.deepEqual(
      pi.received.map((record) => record["type"]),
      [
        "get_available_models",
        "set_model",
        "set_thinking_level",
        "prompt",
        "get_last_assistant_text",
      ],
    );
  }),
);
