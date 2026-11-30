import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import * as Cause from "effect/Cause";
import * as Effect from "effect/Effect";
import * as Deferred from "effect/Deferred";
import * as Fiber from "effect/Fiber";
import * as TestClock from "effect/testing/TestClock";
import * as Queue from "effect/Queue";

import { fakePiConnector, makeFakePiConnection } from "./piConnection.testkit.ts";
import { PiRpcError, type PiRpcRecord } from "./rpc.ts";
import { piSdkVersion } from "./sdk.ts";
import { checkPiProviderStatus } from "./status.ts";

const STARTUP_DIALOG: PiRpcRecord = {
  type: "extension_ui_request",
  id: "ui-1",
  method: "select",
  title: "Allow project MCP server “github”?",
  options: ["Don't allow", "Allow"],
};

/** Pi fails to start, so discovery has nothing to read. */
const piStartupFails = fakePiConnector(() =>
  Effect.fail(new PiRpcError({ operation: "spawn", detail: "RPC startup failed" })),
);

/** Makes the extension-free launch exit before answering, like launch args naming an extension provider. */
const exitsWithoutExtensions = Symbol("exitsWithoutExtensions");

// Text generation lists models with --no-extensions, so its inventory can differ.
const piDiscovery = (
  inventory: unknown,
  extensionFreeInventory: unknown = inventory,
  onExtensionFreeModelRequest: Effect.Effect<void> = Effect.void,
  options: {
    readonly state?: unknown;
    /** Without `--no-approve`, print a project-trust dialog and exit as Pi 1.x does. */
    readonly startupDialog?: boolean;
    /** What `--no-approve` lists once project-local extensions are skipped. */
    readonly declinedProjectInventory?: unknown;
  } = {},
) =>
  fakePiConnector(({ args }) =>
    Effect.gen(function* () {
      const output = yield* Queue.unbounded<PiRpcRecord, Cause.Done>();
      const extensionFree = args.includes("--no-extensions");
      if (options.startupDialog === true && !extensionFree && !args.includes("--no-approve")) {
        yield* Queue.offer(output, STARTUP_DIALOG);
        yield* Queue.end(output);
      } else if (extensionFree && extensionFreeInventory === exitsWithoutExtensions) {
        yield* Queue.end(output);
      }
      const models = extensionFree
        ? extensionFreeInventory
        : args.includes("--no-approve") && options.declinedProjectInventory !== undefined
          ? options.declinedProjectInventory
          : inventory;
      return yield* makeFakePiConnection({
        output,
        receive: (request) =>
          Effect.gen(function* () {
            if (request["type"] === "get_available_models") {
              if (extensionFree) yield* onExtensionFreeModelRequest;
              if (models === null) return;
            }
            const data =
              request["type"] === "get_available_models"
                ? models
                : request["type"] === "get_commands"
                  ? { commands: [] }
                  : request["type"] === "get_state"
                    ? (options.state ?? {})
                    : {};
            yield* Queue.offer(output, {
              type: "response",
              id: request["id"],
              command: request["type"],
              success: true,
              data,
            });
          }),
      });
    }),
  );

const settings = {
  enabled: true,
  binaryPath: "pi",
  launchArgs: "",
  customModels: [],
} as const;

const BROKEN_ADVISORY = {
  status: "broken",
  message: null,
  recommendedVersion: null,
  recommendedRange: ">=1.0.0",
} as const;

describe("PiProvider", () => {
  it.effect("reports a version the policy rates broken as an error", () =>
    Effect.gen(function* () {
      const version = yield* piSdkVersion;
      const snapshot = yield* checkPiProviderStatus(settings, undefined, undefined, () =>
        Effect.succeed(BROKEN_ADVISORY),
      ).pipe(piStartupFails);
      assert.equal(snapshot.status, "error");
      assert.equal(snapshot.version, version);
      assert.include(snapshot.message ?? "", `Pi ${version} does not work`);
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("keeps compatible Pi selectable when optional discovery fails", () =>
    Effect.gen(function* () {
      const snapshot = yield* checkPiProviderStatus(settings).pipe(piStartupFails);
      assert.equal(snapshot.status, "ready");
      assert.equal(snapshot.auth.status, "unknown");
      assert.deepEqual(
        snapshot.models.map((model) => model.slug),
        ["default"],
      );
      assert.include(snapshot.message ?? "", "could not refresh its models and commands");
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("reports a known unauthenticated inventory when Pi returns no usable models", () =>
    Effect.gen(function* () {
      const pi = piDiscovery({ models: [] });
      const snapshot = yield* checkPiProviderStatus(settings).pipe(pi);
      assert.equal(snapshot.status, "warning");
      assert.equal(snapshot.auth.status, "unauthenticated");
      assert.deepEqual(
        snapshot.models.map((model) => model.slug),
        ["default"],
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect.each([
    {
      label: "a pinned model with a runtime --api-key",
      launchArgs: "--provider openai --model gpt-5 --api-key fake-key",
      activeModel: { provider: "openai", id: "gpt-5" },
      message: "Pi default (openai/gpt-5) uses openai, which has no available models in Pi.",
    },
    {
      label: "a pinned model of a provider Pi has no models for",
      activeModel: { provider: "openai", id: "gpt-5" },
      message: "Pi default (openai/gpt-5) uses openai, which has no available models in Pi.",
    },
    {
      label: "an uncatalogued model id of a provider with credentials",
      activeModel: { provider: "anthropic", id: "claude-next" },
      message: undefined,
    },
    {
      label: "an extension model Pi lists as available",
      activeModel: { provider: "router", id: "auto" },
      message: undefined,
    },
  ])("diagnoses Pi's active model readiness for $label", (row) =>
    Effect.gen(function* () {
      const pi = piDiscovery(
        {
          models: [
            { provider: "anthropic", id: "claude-sonnet-4" },
            { provider: "router", id: "auto" },
          ],
        },
        undefined,
        Effect.void,
        { state: { model: row.activeModel } },
      );
      const snapshot = yield* checkPiProviderStatus({
        ...settings,
        launchArgs: row.launchArgs ?? "",
      }).pipe(pi);
      assert.equal(snapshot.status, "ready");
      assert.equal(snapshot.auth.status, "authenticated");
      if (row.message === undefined) assert.isUndefined(snapshot.message);
      else assert.include(snapshot.message ?? "", row.message);
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("marks models that only load with Pi extensions as unusable for text generation", () =>
    Effect.gen(function* () {
      const pi = piDiscovery(
        {
          models: [
            { provider: "anthropic", id: "claude-sonnet-4" },
            { provider: "demo", id: "demo-model" },
          ],
        },
        { models: [{ provider: "anthropic", id: "claude-sonnet-4" }] },
      );
      const snapshot = yield* checkPiProviderStatus(settings).pipe(pi);
      assert.deepEqual(
        snapshot.models.map((model) => [model.slug, model.supportsTextGeneration]),
        [
          ["default", undefined],
          ["anthropic/claude-sonnet-4", undefined],
          ["demo/demo-model", false],
        ],
      );
      assert.equal(snapshot.supportsTextGeneration, undefined);
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect.each([
    { label: "exits before answering", extensionFreeInventory: exitsWithoutExtensions },
    { label: "lists no models", extensionFreeInventory: { models: [] } },
  ])("makes Pi unusable for text generation when Pi without extensions $label", (row) =>
    Effect.gen(function* () {
      const pi = piDiscovery(
        { models: [{ provider: "demo", id: "extension-model" }] },
        row.extensionFreeInventory,
      );
      const snapshot = yield* checkPiProviderStatus({
        ...settings,
        launchArgs: "--provider demo --model extension-model",
        customModels: ["local/custom-alias"],
      }).pipe(pi);
      assert.equal(snapshot.status, "ready");
      assert.equal(snapshot.auth.status, "authenticated");
      // Pi default and custom models still run in chat, so the picker keeps them.
      assert.deepEqual(
        snapshot.models.map((model) => model.slug),
        ["default", "demo/extension-model", "local/custom-alias"],
      );
      assert.equal(snapshot.supportsTextGeneration, false);
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("preserves normal discovery when the extension-free model listing times out", () =>
    Effect.gen(function* () {
      const modelRequested = yield* Deferred.make<void>();
      const pi = piDiscovery(
        { models: [{ provider: "demo", id: "demo-model" }] },
        null,
        Deferred.succeed(modelRequested, undefined).pipe(Effect.asVoid),
      );
      const fiber = yield* checkPiProviderStatus(settings).pipe(pi, Effect.forkChild);
      yield* Deferred.await(modelRequested);
      yield* TestClock.adjust("5 seconds");
      const snapshot = yield* Fiber.join(fiber);
      assert.equal(snapshot.status, "ready");
      assert.equal(snapshot.auth.status, "authenticated");
      assert.deepEqual(
        snapshot.models.map((model) => [model.slug, model.supportsTextGeneration]),
        [
          ["default", undefined],
          ["demo/demo-model", undefined],
        ],
      );
      assert.equal(snapshot.supportsTextGeneration, undefined);
      assert.include(
        snapshot.slashCommands.map((command) => command.name),
        "compact",
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect("advertises a model's service tiers beside its thinking levels", () =>
    Effect.gen(function* () {
      const pi = piDiscovery({
        models: [
          {
            provider: "columbia-codex",
            id: "gpt-6.1-sol",
            reasoning: true,
            serviceTiers: [
              { id: "priority", name: "Fast", description: "2x speed, increased usage" },
              { id: "ultrafast", name: "Ultrafast" },
            ],
          },
          { provider: "anthropic", id: "claude-sonnet-4", reasoning: true },
        ],
      });
      const snapshot = yield* checkPiProviderStatus(settings).pipe(pi);
      const descriptors = (slug: string) =>
        snapshot.models.find((model) => model.slug === slug)?.capabilities?.optionDescriptors ?? [];
      assert.deepEqual(
        descriptors("columbia-codex/gpt-6.1-sol").map((descriptor) => descriptor.id),
        ["thinking", "serviceTier"],
      );
      assert.deepEqual(descriptors("columbia-codex/gpt-6.1-sol")[1], {
        id: "serviceTier",
        label: "Service Tier",
        type: "select",
        options: [
          { id: "default", label: "Standard", isDefault: true },
          { id: "priority", label: "Fast", description: "2x speed, increased usage" },
          { id: "ultrafast", label: "Ultrafast" },
        ],
        currentValue: "default",
      });
      assert.deepEqual(
        descriptors("anthropic/claude-sonnet-4").map((descriptor) => descriptor.id),
        ["thinking"],
      );
    }).pipe(Effect.provide(NodeServices.layer)),
  );

  it.effect.each([
    { launchArgs: "", startupDialog: true, models: ["default", "anthropic/claude-opus"] },
    { launchArgs: "--approve", startupDialog: true, models: ["default"] },
    {
      launchArgs: "",
      startupDialog: false,
      models: ["default", "anthropic/claude-opus", "project/local-model"],
    },
  ])(
    "keeps project trust unless a startup dialog blocks discovery (dialog: $startupDialog, launch args '$launchArgs')",
    (row) =>
      Effect.gen(function* () {
        const pi = piDiscovery(
          {
            models: [
              { provider: "anthropic", id: "claude-opus" },
              { provider: "project", id: "local-model" },
            ],
          },
          undefined,
          undefined,
          {
            startupDialog: row.startupDialog,
            declinedProjectInventory: { models: [{ provider: "anthropic", id: "claude-opus" }] },
          },
        );
        const snapshot = yield* checkPiProviderStatus({
          ...settings,
          launchArgs: row.launchArgs,
        }).pipe(pi);
        assert.deepEqual(
          snapshot.models.map((model) => model.slug),
          row.models,
        );
      }).pipe(Effect.provide(NodeServices.layer)),
  );

  // regression: #18498 a malformed model inventory must not restore stale Pi models
  it.effect.each([
    ["missing models", {}],
    ["missing model id", { models: [{ provider: "anthropic" }] }],
    [
      "mixed valid and invalid models",
      { models: [{ provider: "anthropic", id: "claude-sonnet-4" }, { provider: "openrouter" }] },
    ],
  ] as const)("reports unknown authentication when Pi discovery returns %s", (_label, inventory) =>
    Effect.gen(function* () {
      const pi = piDiscovery(inventory);
      const snapshot = yield* checkPiProviderStatus(settings).pipe(pi);
      assert.equal(snapshot.status, "ready");
      assert.equal(snapshot.auth.status, "unknown");
    }).pipe(Effect.provide(NodeServices.layer)),
  );
});
