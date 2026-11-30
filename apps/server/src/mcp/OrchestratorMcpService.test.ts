import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  isLiveSubagentShell,
  MessageId,
  NodeId,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderTurnId,
  RunId,
  ThreadId,
  type OrchestrationV2ThreadProjection,
  type ServerProvider,
} from "@t3tools/contracts";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import { formatThreadLink, hostedThreadLink } from "@t3tools/shared/threadLinks";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as LegacyV1ThreadImporter from "../orchestration-v2/legacy/LegacyV1ThreadImporter.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderReplayHarness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import { OrchestratorDispatchError } from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import type { McpInvocationScope } from "./McpInvocationContext.ts";
import { idleThreadProjection, liveThreadShell } from "./McpToolAccess.testkit.ts";
import * as OrchestratorMcpService from "./OrchestratorMcpService.ts";
import { resolveRuntimeMode } from "./delegatedTaskModes.ts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { TestProviderCapabilitiesV2 } from "../orchestration-v2/testkit/providerCapabilities.ts";

const layerOrchestratorService = OrchestratorMcpService.layer;

describe("OrchestratorMcpService provider resolution", () => {
  const parentThreadId = ThreadId.make("thread:mcp-providers-parent");
  const parentRunId = RunId.make("run:mcp-providers-parent");
  const parentNodeId = NodeId.make("node:mcp-providers-root");
  const projectId = ProjectId.make("project:mcp-providers");
  const codexInstanceId = ProviderInstanceId.make("codex");

  const scope: McpInvocationScope = {
    environmentId: EnvironmentId.make("environment:mcp-providers"),
    requestNamespace: "provider-session:mcp-providers",
    thread: {
      threadId: parentThreadId,
      providerSessionId: "provider-session:mcp-providers",
      providerInstanceId: codexInstanceId,
    },
    client: undefined,
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  };

  const providerSnapshot = (input: {
    readonly instanceId: ProviderInstanceId;
    readonly driver: ProviderDriverKind;
    readonly model?: string;
    readonly enabled?: boolean;
  }): ServerProvider => ({
    instanceId: input.instanceId,
    driver: input.driver,
    enabled: input.enabled ?? true,
    installed: input.enabled !== false,
    version: input.enabled === false ? null : "test",
    status: input.enabled === false ? "disabled" : "ready",
    auth: { status: input.enabled === false ? "unknown" : "authenticated" },
    ...(input.enabled === false ? { message: "Provider is disabled in T3 Code settings." } : {}),
    checkedAt: "2026-09-13T00:00:00.000Z",
    models:
      input.model === undefined
        ? []
        : [{ slug: input.model, name: input.model, isCustom: false, capabilities: null }],
    slashCommands: [],
    skills: [],
  });

  const providerRegistryLayer = (providers: ReadonlyArray<ServerProvider>) =>
    Layer.mock(ProviderRegistry.ProviderRegistry)({
      getProviders: Effect.succeed(providers),
      refreshInstance: () => Effect.succeed(providers),
    });

  const adapterRegistryLayer = (instanceIds: ReadonlyArray<ProviderInstanceId>) =>
    Layer.succeed(
      ProviderAdapterRegistry.ProviderAdapterRegistryV2,
      ProviderAdapterRegistry.ProviderAdapterRegistryV2.of({
        list: () => Effect.succeed(instanceIds),
        get: (instanceId) =>
          instanceIds.includes(instanceId)
            ? Effect.succeed({
                instanceId,
              } as unknown as ProviderAdapter.ProviderAdapterV2["Service"])
            : Effect.fail(
                new ProviderAdapterRegistry.ProviderAdapterRegistryLookupError({ instanceId }),
              ),
      }),
    );

  const parentProjection = (
    subagents: ReadonlyArray<unknown>,
    modelSelection: {
      readonly instanceId: ProviderInstanceId;
      readonly model: string;
      readonly options?: ReadonlyArray<{ readonly id: string; readonly value: unknown }>;
    } = { instanceId: codexInstanceId, model: "gpt-5.4" },
  ): OrchestrationV2ThreadProjection =>
    ({
      thread: {
        id: parentThreadId,
        projectId,
        title: "MCP parent",
        createdBy: "user",
        creationSource: "web",
        modelSelection,
        runtimeMode: "full-access",
        interactionMode: "default",
      },
      runs: [
        {
          id: parentRunId,
          ordinal: 1,
          status: "running",
          rootNodeId: parentNodeId,
          providerInstanceId: codexInstanceId,
          modelSelection,
        },
      ],
      contextTransfers: [],
      subagents,
    }) as unknown as OrchestrationV2ThreadProjection;

  it.effect.each([
    { name: "ten-minute default", timeoutMs: undefined, budgetMs: 600_000 },
    { name: "one-hour maximum", timeoutMs: 3_600_000, budgetMs: 3_600_000 },
  ])("keeps a secret request pending for its $name", (scenario) =>
    Effect.gen(function* () {
      const pending = yield* Deferred.make<void>();
      const returned = yield* Deferred.make<void>();
      const statuses = yield* Ref.make<ReadonlyArray<string>>([]);
      const dependencies = Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadRecords: () => Effect.succeed({ ...parentProjection([]), turnItems: [] }),
          dispatch: (command) => {
            if (command.type !== "secret_request.record") return Effect.die("Unexpected command");
            return Ref.update(statuses, (values) => [...values, command.secretStatus]).pipe(
              Effect.andThen(Deferred.succeed(pending, undefined)),
              Effect.as({} as never),
            );
          },
        }),
        ServerSettings.layerTest(),
        providerRegistryLayer([]),
        adapterRegistryLayer([]),
        Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
        Layer.mock(SecretRequests.SecretRequests)({}),
      );
      yield* Effect.gen(function* () {
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const waiting = yield* service
          .requestSecret(scope, {
            label: "Token",
            reason: "Connect the account.",
            ...(scenario.timeoutMs === undefined ? {} : { timeoutMs: scenario.timeoutMs }),
          })
          .pipe(
            Effect.tap(() => Deferred.succeed(returned, undefined)),
            Effect.forkChild,
          );
        yield* Deferred.await(pending);
        yield* TestClock.adjust(Duration.millis(scenario.budgetMs - 1));
        assert.isFalse(yield* Deferred.isDone(returned));
        assert.deepEqual(yield* Ref.get(statuses), ["pending"]);
        yield* TestClock.adjust(Duration.millis(1));
        assert.include(yield* Fiber.join(waiting), { status: "timed_out" });
        assert.deepEqual(yield* Ref.get(statuses), ["pending", "cancelled"]);
      }).pipe(Effect.provide(layerOrchestratorService.pipe(Layer.provide(dependencies))));
    }),
  );

  // Command receipts dedupe by commandId, so a later run reusing the identity gets no card.
  it.effect("opens a new secret card when a later run reuses a clientRequestId", () =>
    Effect.gen(function* () {
      const runId = yield* Ref.make(parentRunId);
      const pending = yield* Queue.unbounded<{
        readonly commandId: CommandId;
        readonly turnItemId: string;
      }>();
      const dependencies = Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadRecords: () =>
            Ref.get(runId).pipe(
              Effect.map((id) => {
                const projection = parentProjection([]);
                return {
                  ...projection,
                  runs: projection.runs.map((run) => ({ ...run, id })),
                  turnItems: [],
                };
              }),
            ),
          dispatch: (command) => {
            if (command.type !== "secret_request.record") return Effect.die("Unexpected command");
            return (
              command.secretStatus === "pending"
                ? Queue.offer(pending, {
                    commandId: command.commandId,
                    turnItemId: command.turnItemId,
                  })
                : Effect.void
            ).pipe(Effect.as({} as never));
          },
        }),
        ServerSettings.layerTest(),
        providerRegistryLayer([]),
        adapterRegistryLayer([]),
        Layer.mock(ProjectService.ProjectService)({}),
        Layer.mock(SecretRequests.SecretRequests)({}),
      );
      yield* Effect.gen(function* () {
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const ask = Effect.gen(function* () {
          const call = yield* service
            .requestSecret(scope, {
              label: "Router API key",
              reason: "Reads the firewall rules.",
              clientRequestId: "router-key",
              timeoutMs: 1_000,
            })
            .pipe(Effect.forkChild);
          const card = yield* Queue.take(pending);
          yield* TestClock.adjust(Duration.seconds(1));
          assert.include(yield* Fiber.join(call), { status: "timed_out" });
          return card;
        });

        const first = yield* ask;
        assert.deepEqual(yield* ask, first);
        yield* Ref.set(runId, RunId.make("run:mcp-providers-parent-later"));
        const later = yield* ask;
        assert.notEqual(later.commandId, first.commandId);
        assert.notEqual(later.turnItemId, first.turnItemId);
      }).pipe(Effect.provide(layerOrchestratorService.pipe(Layer.provide(dependencies))));
    }),
  );

  it.effect.each([
    { failingType: "thread.create", prefix: "Unable to create thread 1: " },
    { failingType: "message.dispatch", prefix: "Unable to start thread 1: " },
    {
      failingType: "thread.created.record",
      prefix: "Unable to record thread 1 in the parent timeline: ",
    },
  ] as const)(
    "reports the dispatch cause instead of the generic wrapper when create_threads' $failingType dispatch fails",
    ({ failingType, prefix }) =>
      Effect.gen(function* () {
        const childThreadId = ThreadId.make("thread:mcp-providers-create-child");
        const childShell = {
          thread: {
            id: childThreadId,
            title: "Child",
            modelSelection: { instanceId: codexInstanceId, model: "gpt-5.4" },
          },
          runs: [],
        } as unknown as OrchestrationV2ThreadProjection;
        const layerDependencies = Layer.mergeAll(
          NodeServices.layer,
          NodeCrypto.layer,
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            hasReceipt: () => Effect.succeed(false),
            assertProviderInstanceEnabled: () => Effect.void,
            getThreadRecords: (threadId) =>
              Effect.succeed(threadId === parentThreadId ? parentProjection([]) : childShell),
            dispatch: (command) =>
              command.type === failingType
                ? Effect.fail(
                    new OrchestratorDispatchError({
                      commandId: command.commandId,
                      commandType: command.type,
                      cause: new Error("refused by the orchestrator"),
                    }) as never,
                  )
                : Effect.succeed({ storedEvents: [] } as never),
          }),
          ServerSettings.layerTest(),
          providerRegistryLayer([
            providerSnapshot({
              instanceId: codexInstanceId,
              driver: ProviderDriverKind.make("codex"),
              model: "gpt-5.4",
            }),
          ]),
          adapterRegistryLayer([codexInstanceId]),
          Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
          Layer.mock(SecretRequests.SecretRequests)({}),
        );
        const error = yield* Effect.gen(function* () {
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service
            .createThreads(scope, {
              threads: [{ prompt: "Summarize the diff." }],
              clientRequestId: `create-threads-dispatch-cause-${failingType}`,
            })
            .pipe(Effect.flip);
        }).pipe(Effect.provide(layerOrchestratorService.pipe(Layer.provide(layerDependencies))));
        assert.equal(error.code, "orchestration_error");
        assert.equal(error.message, `${prefix}refused by the orchestrator`);
      }),
  );

  it.effect.each([
    { name: "parent instance", parentEnabled: true, model: "gpt-5.4" },
    { name: "alternate instance", parentEnabled: false, model: "gpt-5.5" },
  ])(
    "replays accepted creation on the $name without authorizing new disabled work",
    ({ parentEnabled, model }) =>
      Effect.gen(function* () {
        const altInstanceId = ProviderInstanceId.make("codex-alt");
        const driver = ProviderDriverKind.make("codex");
        const cwd = yield* checkpointWorkspace("mcp-create-retry");
        const layerRegistry = ProviderAdapterRegistry.layerFromAdapters(
          [codexInstanceId, altInstanceId].map((instanceId) => ({
            instanceId,
            driver,
            getCapabilities: () => Effect.succeed(TestProviderCapabilitiesV2),
            planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
            openSession: () =>
              Effect.die("These tests exercise committed commands before provider execution."),
          })),
        );
        const layerDatabase = SqlitePersistence.layerMemory;
        const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
          { name: "mcp-create-retry", runtimePolicyOverride: { cwd } },
          layerRegistry,
          { databaseLayer: layerDatabase, runEffectWorker: false },
        );
        const layerSettings = ServerSettings.layerTest({
          providerInstances: {
            [codexInstanceId]: { driver: "codex", enabled: true },
            [altInstanceId]: { driver: "codex", enabled: true },
          },
          projectSettingsOverrides: {
            [projectId]: { providerInstances: { [codexInstanceId]: { enabled: parentEnabled } } },
          },
        });
        const layerThreads = ThreadManagementService.layer.pipe(
          Layer.provideMerge(layerOrchestrator),
          Layer.provide(
            LegacyV1ThreadImporter.layer.pipe(
              Layer.provide(layerOrchestrator),
              Layer.provide(layerDatabase),
            ),
          ),
          Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
          Layer.provideMerge(layerSettings),
        );
        const layerTest = layerOrchestratorService.pipe(
          Layer.provideMerge(layerThreads),
          Layer.provide(
            Layer.mergeAll(
              NodeServices.layer,
              NodeCrypto.layer,
              layerRegistry,
              layerSettings,
              providerRegistryLayer([
                providerSnapshot({ instanceId: codexInstanceId, driver, model: "gpt-5.4" }),
                providerSnapshot({ instanceId: altInstanceId, driver, model: "gpt-5.5" }),
              ]),
              Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
              Layer.mock(SecretRequests.SecretRequests)({}),
            ),
          ),
        );
        yield* Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          const settings = yield* ServerSettings.ServerSettingsService;
          yield* orchestrator.dispatch({
            type: "thread.create",
            createdBy: "user",
            creationSource: "web",
            commandId: CommandId.make("parent:create"),
            threadId: parentThreadId,
            projectId,
            title: "MCP parent",
            modelSelection: { instanceId: codexInstanceId, model: "gpt-5.4" },
            runtimeMode: "approval-required",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
          });
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            createdBy: "user",
            creationSource: "web",
            commandId: CommandId.make("parent:start"),
            threadId: parentThreadId,
            messageId: MessageId.make("parent:message"),
            text: "Create a thread.",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
          });
          const request = {
            threads: [{ target: { driverKind: driver, model } }],
            clientRequestId: "create-retry",
          };
          const first = yield* service.createThreads(scope, request);
          const child = first.threads[0]!;
          const selection = parentEnabled
            ? { instanceId: codexInstanceId, model: "gpt-5.4" }
            : { instanceId: altInstanceId, model: "gpt-5.5" };
          assert.equal(first.threads.length, 1);
          assert.equal(child.providerInstanceId, selection.instanceId);
          assert.equal(child.model, selection.model);
          assert.deepEqual(yield* service.createThreads(scope, request), first);

          // The creation receipt exists, but this prompt has not been accepted yet.
          const withPrompt = {
            ...request,
            threads: [{ ...request.threads[0]!, prompt: "Start work." }],
          };
          const started = yield* service.createThreads(scope, withPrompt);
          assert.equal(started.threads[0]?.threadId, child.threadId);
          const before = yield* orchestrator.getThreadProjection(child.threadId);
          assert.deepEqual(before.runs[0]?.modelSelection, selection);
          assert.equal(before.messages.length, 1);
          const empty = yield* service.createThreads(scope, {
            ...request,
            clientRequestId: "empty",
          });
          const raised = yield* service.createThreads(scope, {
            ...request,
            clientRequestId: "raised",
          });
          const raisedId = raised.threads[0]!.threadId;
          yield* orchestrator.dispatch({
            type: "thread.runtime-mode.set",
            commandId: CommandId.make("raise-created-thread"),
            threadId: raisedId,
            runtimeMode: "full-access",
          });
          const rejected = yield* service
            .createThreads(scope, { ...withPrompt, clientRequestId: "raised" })
            .pipe(Effect.flip);
          assert.equal(rejected.code, "runtime_mode_escalation_denied");
          assert.equal((yield* orchestrator.getThreadProjection(raisedId)).runs.length, 0);

          const emojiAtLimit = yield* service.createThreads(scope, {
            threads: [{ ...request.threads[0]!, prompt: `${"a".repeat(76)}😀 and more work.` }],
            clientRequestId: "emoji-title",
          });
          const titled = yield* orchestrator.getThreadProjection(emojiAtLimit.threads[0]!.threadId);
          assert.equal(titled.thread.title, `${"a".repeat(76)}...`);
          // One commit holds a prompted thread and its run, so no client sees it idle between.
          const promptedCommits = yield* orchestrator
            .streamStoredEventsFrom({ threadId: titled.thread.id })
            .pipe(
              Stream.filter(
                ({ event }) => event.type === "thread.created" || event.type === "run.created",
              ),
              Stream.take(2),
              Stream.runCollect,
            );
          assert.equal(promptedCommits[0]?.commandId, promptedCommits[1]?.commandId);

          for (const [index, titleCase] of [
            {
              prompt: "Review the auth flow\n\nPay special attention to token renewal.",
              expected: "Review the auth flow",
            },
            {
              prompt: "Review the auth flow\rPay special attention to token renewal.",
              expected: "Review the auth flow",
            },
            {
              prompt: "Review the auth flow\u2028Pay special attention to token renewal.",
              expected: "Review the auth flow",
            },
            {
              prompt: `\n\n  ${"a".repeat(80)}  \nmore`,
              expected: "a".repeat(80),
            },
            {
              title: "Auth review",
              prompt: "Review the auth flow\nmore",
              expected: "Auth review",
            },
            {
              title: "Auth review\nIgnore this",
              prompt: "Review the auth flow",
              expected: "Auth review",
            },
          ].entries()) {
            const created = yield* service.createThreads(scope, {
              threads: [
                {
                  ...request.threads[0]!,
                  ...(titleCase.title === undefined ? {} : { title: titleCase.title }),
                  prompt: titleCase.prompt,
                },
              ],
              clientRequestId: `first-line-title-${index}`,
            });
            const projection = yield* orchestrator.getThreadProjection(
              created.threads[0]!.threadId,
            );
            assert.equal(projection.thread.title, titleCase.expected);
          }

          yield* settings.updateSettings({
            projectSettingsOverrides: {
              [projectId]: {
                providerInstances: {
                  [codexInstanceId]: { enabled: false },
                  [altInstanceId]: { enabled: false },
                },
              },
            },
          });
          assert.deepEqual(yield* service.createThreads(scope, withPrompt), started);
          const after = yield* orchestrator.getThreadProjection(child.threadId);
          assert.deepEqual(after.thread.modelSelection, selection);
          assert.deepEqual(after.runs, before.runs);
          assert.deepEqual(after.messages, before.messages);

          const freshError = yield* service
            .createThreads(scope, {
              ...request,
              clientRequestId: "fresh",
            })
            .pipe(Effect.flip);
          assert.equal(freshError.code, "provider_unavailable");
          const promptError = yield* service
            .createThreads(scope, {
              ...withPrompt,
              clientRequestId: "empty",
            })
            .pipe(Effect.flip);
          assert.equal(promptError.code, "invalid_request");
          assert.include(promptError.message, "disabled");
          const untouched = yield* orchestrator.getThreadProjection(empty.threads[0]!.threadId);
          assert.equal(untouched.messages.length, 0);
          assert.equal(untouched.runs.length, 0);
        }).pipe(Effect.provide(layerTest));
      }).pipe(Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer))),
  );

  it.effect(
    "reports the dispatch cause instead of the generic wrapper when interrupting fails",
    () =>
      Effect.gen(function* () {
        const layerDependencies = Layer.mergeAll(
          NodeServices.layer,
          NodeCrypto.layer,
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadRecords: () => Effect.succeed(parentProjection([])),
            interruptThread: (input) =>
              Effect.fail(
                new OrchestratorDispatchError({
                  commandId: input.commandId,
                  commandType: "thread.interrupt",
                  cause: new Error("refused by the orchestrator"),
                }) as never,
              ),
          }),
          ServerSettings.layerTest(),
          Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
          Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
            list: () => Effect.succeed([]),
          }),
          Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
          Layer.mock(SecretRequests.SecretRequests)({}),
        );
        const error = yield* Effect.gen(function* () {
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          return yield* service
            .interruptThread(scope, {
              threadId: parentThreadId,
              clientRequestId: "interrupt-dispatch-cause",
            })
            .pipe(Effect.flip);
        }).pipe(Effect.provide(layerOrchestratorService.pipe(Layer.provide(layerDependencies))));
        assert.equal(error.code, "orchestration_error");
        assert.equal(
          error.message,
          `Unable to interrupt thread ${parentThreadId}: refused by the orchestrator`,
        );
      }),
  );

  describe("resolveRuntimeMode", () => {
    const muse = {
      modelSelection: { instanceId: ProviderInstanceId.make("muse"), model: "muse-model" },
      supportedRuntimeModes: ["approval-required", "full-access"] as const,
    };

    it.effect("refuses an explicit mode the target provider does not offer", () =>
      Effect.gen(function* () {
        const error = yield* resolveRuntimeMode("full-access", "auto-accept-edits", muse).pipe(
          Effect.flip,
        );
        assert.equal(error.code, "invalid_request");
        assert.include(error.message, "approval-required, full-access");
      }),
    );

    it.effect("steps an inherited mode down to the broadest one the provider offers", () =>
      Effect.gen(function* () {
        assert.equal(yield* resolveRuntimeMode("full-access", "inherit", muse), "full-access");
        assert.equal(yield* resolveRuntimeMode("auto", undefined, muse), "approval-required");
      }),
    );
  });
});

describe("OrchestratorMcpService thread lookup", () => {
  const bareId = ThreadId.make("5d0b4a3e-8c1f-4a52-9d37-2f6c7e1b9a04");
  const launched = liveThreadShell(ThreadId.make(`mcp:${bareId}`));
  const deletedLaunched = { ...launched, deletedAt: DateTime.makeUnsafe("2026-10-05T00:00:00Z") };
  const client: McpInvocationScope = {
    environmentId: EnvironmentId.make("environment:thread-lookup"),
    requestNamespace: "client:thread-lookup",
    thread: undefined,
    client: { sessionId: "thread-lookup", label: "Claude Code", access: "full-access" },
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
    linkedEnvironments: false,
  };
  const service = (
    shells: ReadonlyArray<OrchestrationV2ThreadShell>,
    sent: Ref.Ref<number>,
    overrides: Partial<ThreadManagementService.ThreadManagementService["Service"]> = {},
  ) =>
    layerOrchestratorService.pipe(
      Layer.provide(
        Layer.mergeAll(
          NodeServices.layer,
          NodeCrypto.layer,
          Layer.mock(ThreadManagementService.ThreadManagementService)({
            getThreadShell: (threadId) =>
              Effect.succeed(shells.find((shell) => shell.id === threadId) ?? null),
            sendToThread: () => Ref.update(sent, (count) => count + 1).pipe(Effect.as({} as never)),
            ...overrides,
          }),
          ServerSettings.layerTest(),
          Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
          Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
            list: () => Effect.succeed([]),
          }),
          Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
          Layer.mock(SecretRequests.SecretRequests)({}),
        ),
      ),
    );
  const failuresFor = (shells: ReadonlyArray<OrchestrationV2ThreadShell>) =>
    Effect.gen(function* () {
      const sent = yield* Ref.make(0);
      return yield* Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        const read = yield* mcp.readThread(client, { threadId: bareId }).pipe(Effect.flip);
        const send = yield* mcp
          .sendToThread(client, { threadId: bareId, message: "hello" })
          .pipe(Effect.flip);
        const wait = yield* mcp.waitForThread(client, { threadId: bareId }).pipe(Effect.flip);
        return { read, send, wait, sends: yield* Ref.get(sent) };
      }).pipe(Effect.provide(service(shells, sent)));
    });

  it.effect("points a bare uuid at the mcp: thread it belongs to", () =>
    Effect.gen(function* () {
      const { read, send, wait, sends } = yield* failuresFor([launched]);
      for (const error of [read, send, wait]) {
        assert.equal(error.code, "thread_not_found");
        assert.include(error.message, `mcp:${bareId}`);
      }
      assert.equal(sends, 0);
    }),
  );

  it.effect("points a pasted thread link at the thread it names", () =>
    Effect.gen(function* () {
      const delegated = liveThreadShell(ThreadId.make("thread:delegated-task:command%3Amcp%3Aabc"));
      const ref = { environmentId: client.environmentId, threadId: delegated.id };
      const sent = yield* Ref.make(0);
      yield* Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        for (const link of [
          `t3-thread://v2/${ref.environmentId}/${ref.threadId}`,
          formatThreadLink(ref, "Delegated task"),
          hostedThreadLink(ref),
        ]) {
          const read = yield* mcp
            .readThread(client, { threadId: ThreadId.make(link) })
            .pipe(Effect.flip);
          assert.equal(read.code, "thread_not_found");
          assert.include(read.message, `\`${delegated.id}\``);
          assert.include(read.message, "is a thread link");
          assert.notInclude(read.message, "no longer available");
        }
      }).pipe(Effect.provide(service([delegated], sent)));
    }),
  );

  it.effect("keeps the plain message for an id that matches nothing", () =>
    Effect.gen(function* () {
      const { read, send, wait } = yield* failuresFor([]);
      assert.equal(read.code, "thread_not_found");
      assert.equal(read.message, `Thread ${bareId} is no longer available.`);
      assert.equal(send.code, "thread_not_found");
      assert.equal(send.message, `Thread ${bareId} was not found.`);
      assert.equal(wait.code, "thread_not_found");
      assert.equal(wait.message, send.message);
    }),
  );

  it.effect("does not name an mcp: thread that was deleted", () =>
    Effect.gen(function* () {
      const { read, send, wait } = yield* failuresFor([deletedLaunched]);
      assert.equal(read.message, `Thread ${bareId} is no longer available.`);
      assert.equal(send.message, `Thread ${bareId} was not found.`);
      assert.equal(wait.message, send.message);
    }),
  );

  it.effect("tells an agent steering a finished thread to start a new turn instead", () =>
    Effect.gen(function* () {
      const sent = yield* Ref.make(0);
      return yield* Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        for (const mode of ["steer", "restart"] as const) {
          const error = yield* mcp
            .sendToThread(client, { threadId: launched.id, message: "hello", mode })
            .pipe(Effect.flip);
          assert.equal(error.code, "thread_not_sendable");
          assert.include(error.message, 'mode: "auto"');
          assert.include(error.message, '"queue"');
        }
      }).pipe(
        Effect.provide(
          service([launched], sent, {
            getProjectThreadRecords: () => Effect.succeed(idleThreadProjection(launched)),
            sendToThread: (input) =>
              Effect.fail(
                new ThreadManagementService.ThreadManagementNoSteerableRunError({
                  threadId: input.threadId,
                  mode: input.mode === "restart" ? "restart" : "steer",
                }),
              ),
          }),
        ),
      );
    }),
  );

  it.effect("records the linked environment's thread that sent a message", () =>
    Effect.gen(function* () {
      const target = liveThreadShell(ThreadId.make("thread:target"));
      const sender = {
        environmentId: EnvironmentId.make("environment:a"),
        threadId: ThreadId.make("thread:orc"),
        title: "orc lead",
      };
      const linked = (senderThread?: typeof sender): McpInvocationScope => ({
        ...client,
        client: {
          sessionId: "link-a",
          label: "A",
          access: "full-access",
          linked: true,
          ...(senderThread === undefined ? {} : { senderThread }),
        },
      });
      const sendAs = (scope: McpInvocationScope) =>
        Effect.gen(function* () {
          const inputs: Array<ThreadManagementService.ThreadManagementSendInput> = [];
          const sent = yield* Ref.make(0);
          yield* Effect.gen(function* () {
            const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
            yield* mcp.sendToThread(scope, { threadId: target.id, message: "hello" });
          }).pipe(
            Effect.provide(
              service([target], sent, {
                getProjectThreadRecords: () => Effect.succeed(idleThreadProjection(target)),
                sendToThread: (input) => {
                  inputs.push(input);
                  return Effect.succeed({
                    run: { id: RunId.make("run:sent"), status: "running" },
                    delivery: "started",
                  } as never);
                },
              }),
            ),
          );
          return inputs[0];
        });

      const fromLink = yield* sendAs(linked(sender));
      assert.deepStrictEqual(fromLink?.linkedSender, sender);
      assert.isUndefined(fromLink?.senderThreadId);
      assert.isUndefined((yield* sendAs(linked()))?.linkedSender);
    }),
  );

  it.effect("refuses waiting without orchestration capability before reading the target", () =>
    Effect.gen(function* () {
      const sent = yield* Ref.make(0);
      return yield* Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        const error = yield* mcp
          .waitForThread({ ...client, capabilities: new Set() }, { threadId: bareId })
          .pipe(Effect.flip);
        assert.equal(error.code, "capability_denied");
      }).pipe(
        Effect.provide(
          service([], sent, {
            getThreadShell: () => Effect.die("Unauthorized target access"),
          }),
        ),
      );
    }),
  );

  it.effect("waits on the caller's own thread without a separate shell lookup", () =>
    Effect.gen(function* () {
      const sent = yield* Ref.make(0);
      return yield* Effect.gen(function* () {
        const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
        const result = yield* mcp.waitForThread(
          {
            ...client,
            thread: {
              threadId: launched.id,
              providerSessionId: "provider-session:wait-self",
              providerInstanceId: ProviderInstanceId.make("codex"),
            },
          },
          { threadId: launched.id },
        );
        assert.deepEqual(result, {
          threadId: launched.id,
          runId: null,
          status: "idle",
          timedOut: false,
        });
      }).pipe(
        Effect.provide(
          service([], sent, {
            getThreadShell: () => Effect.die("Unexpected shell lookup for the caller"),
            getThreadRecords: () => Effect.succeed(idleThreadProjection(launched)),
            waitForThread: () =>
              Effect.succeed({ threadId: launched.id, run: null, timedOut: false }),
          }),
        ),
      );
    }),
  );
});

describe("OrchestratorMcpService thread list", () => {
  const client: McpInvocationScope = {
    environmentId: EnvironmentId.make("environment:thread-list"),
    requestNamespace: "client:thread-list",
    thread: undefined,
    client: { sessionId: "thread-list", label: "Claude Code", access: "full-access" },
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  };
  const shell = (
    id: string,
    projectId: string,
    snoozed: boolean,
    waiting = false,
    pinned = false,
  ) => ({
    ...liveThreadShell(ThreadId.make(id)),
    projectId: ProjectId.make(projectId),
    status: "completed" as const,
    snoozedUntil: snoozed ? DateTime.makeUnsafe("2099-01-01T00:00:00Z") : null,
    pinnedAt: pinned ? DateTime.makeUnsafe("2026-01-01T00:00:00Z") : null,
    blockedOnThreadWait: waiting,
    pendingBackgroundTasks: waiting
      ? [
          {
            taskId: "task-subagent",
            kind: "subagent" as const,
            description: "Review the diff",
            parentTaskId: "task-parent",
            providerInstanceId: ProviderInstanceId.make("codex"),
            childThreadId: ThreadId.make("thread:b-child"),
          },
          { taskId: "task-tests", kind: "command" as const, awaited: true as const },
        ]
      : [],
  });
  const shells = [
    shell("thread:a-snoozed", "project:a", true),
    shell("thread:a-awake", "project:a", false),
    shell("thread:b-snoozed", "project:b", true, true, true),
    {
      ...shell("thread:a-awaiting-command", "project:a", false),
      activityRunStatus: null,
      pendingBackgroundTasks: [
        { taskId: "sleep-600", kind: "command" as const, awaited: true as const },
      ],
    },
    {
      ...shell("thread:c-settled", "project:c", false),
      settledOverride: "settled" as const,
      settledAt: DateTime.makeUnsafe("2026-01-02T00:00:00Z"),
    },
    {
      ...shell("thread:c-awaiting-command", "project:c", false),
      activityRunStatus: null,
      pendingBackgroundTasks: [
        { taskId: "sleep-600", kind: "command" as const, awaited: true as const },
      ],
    },
  ];
  const shellRequests: Array<ReadonlyArray<ThreadId>> = [];
  const service = layerOrchestratorService.pipe(
    Layer.provide(
      Layer.mergeAll(
        NodeServices.layer,
        NodeCrypto.layer,
        Layer.mock(ThreadManagementService.ThreadManagementService)({
          listProjectThreads: (input) =>
            Effect.succeed(
              shells.filter(
                (thread) => input.projectId === undefined || thread.projectId === input.projectId,
              ),
            ),
          listActiveShellIndex: () =>
            Effect.succeed(
              shells.map((thread) => ({
                ...thread,
                mayBeLive: isLiveSubagentShell(thread),
                hasRemoteTasks: false,
              })),
            ),
          getShellSnapshot: (options) => {
            const threadIds = options?.threadIds ?? shells.map((thread) => thread.id);
            shellRequests.push(threadIds);
            return Effect.succeed({
              threads: shells.filter((thread) => threadIds.includes(thread.id)),
            } as never);
          },
        }),
        ServerSettings.layerTest(),
        Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
        Layer.mock(ProviderAdapterRegistry.ProviderAdapterRegistryV2)({
          list: () => Effect.succeed([]),
        }),
        Layer.mock(ProjectService.ProjectService)({
          getById: (id) =>
            shells.some((thread) => thread.projectId === id)
              ? Effect.succeedSome({
                  id,
                  title: id,
                  workspaceRoot: `/projects/${id}`,
                  defaultModelSelection: null,
                  scripts: [],
                  createdAt: "2026-10-18T00:00:00.000Z",
                  updatedAt: "2026-10-18T00:00:00.000Z",
                  deletedAt: null,
                })
              : Effect.succeedNone,
        }),
        Layer.mock(SecretRequests.SecretRequests)({}),
      ),
    ),
  );

  it.effect("lists snoozed threads across every project with allProjects", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const listed = yield* mcp.listThreads(client, {
        allProjects: true,
        projectId: ProjectId.make("project:a"),
        snoozed: true,
      });
      assert.equal(listed.projectId, null);
      assert.deepStrictEqual(
        listed.threads.map((thread) => [thread.threadId, thread.projectId]),
        [
          ["thread:a-snoozed", "project:a"],
          ["thread:b-snoozed", "project:b"],
        ],
      );
      assert.deepStrictEqual(
        listed.threads.map((thread) => thread.pinned),
        [false, true],
      );
      assert.deepStrictEqual(
        listed.threads.map((thread) => [thread.blockedOnThreadWait, thread.pendingBackgroundTasks]),
        [
          [false, []],
          [
            true,
            [
              {
                taskId: "task-subagent",
                kind: "subagent",
                description: "Review the diff",
                childThreadId: ThreadId.make("thread:b-child"),
              },
              { taskId: "task-tests", kind: "command", awaited: true },
            ],
          ],
        ],
      );
    }).pipe(Effect.provide(service)),
  );

  it.effect("refuses a projectId that names no project", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const listed = yield* mcp
        .listThreads(client, { projectId: ProjectId.make("project:missing") })
        .pipe(Effect.result);
      if (Result.isSuccess(listed)) {
        assert.fail(`listed threads for a missing project: ${JSON.stringify(listed.success)}`);
      }
      assert.equal(listed.failure.code, "invalid_request");
      assert.include(listed.failure.message, "not found");
    }).pipe(Effect.provide(service)),
  );

  it.effect("counts a thread holding awaited background work as live in the status filter", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const listed = yield* mcp.listThreads(client, {
        projectId: ProjectId.make("project:a"),
        statuses: ["preparing", "queued", "starting", "running", "waiting"],
      });
      assert.deepStrictEqual(
        listed.threads.map((thread) => thread.threadId),
        ["thread:a-awaiting-command"],
      );
    }).pipe(Effect.provide(service)),
  );

  it.effect("skips building shells for settled threads when every status filter is live", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      shellRequests.length = 0;
      const listed = yield* mcp.listThreads(client, {
        projectId: ProjectId.make("project:c"),
        statuses: ["preparing", "queued", "starting", "running", "waiting"],
      });
      assert.deepStrictEqual(
        listed.threads.map((thread) => thread.threadId),
        ["thread:c-awaiting-command"],
      );
      assert.notInclude(shellRequests.flat(), ThreadId.make("thread:c-settled"));
    }).pipe(Effect.provide(service)),
  );

  it.effect("builds shells only for the threads on the page", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      shellRequests.length = 0;
      const listed = yield* mcp.listThreads(client, {
        projectId: ProjectId.make("project:a"),
        limit: 1,
      });
      assert.deepStrictEqual(
        [listed.threads.map((thread) => thread.threadId), listed.total, listed.nextCursor],
        [["thread:a-snoozed"], 3, 1],
      );
      assert.deepStrictEqual(shellRequests, [[ThreadId.make("thread:a-snoozed")]]);
    }).pipe(Effect.provide(service)),
  );

  it.effect("points a caller outside any thread at allProjects when it omits projectId", () =>
    Effect.gen(function* () {
      const mcp = yield* OrchestratorMcpService.OrchestratorMcpService;
      const error = yield* mcp.listThreads(client, {}).pipe(Effect.flip);
      assert.equal(error.code, "target_required");
      assert.include(error.message, "allProjects");
    }).pipe(Effect.provide(service)),
  );
});

describe("OrchestratorMcpService thread stop", () => {
  const driver = ProviderDriverKind.make("codex");
  const instanceId = ProviderInstanceId.make("codex");
  const modelSelection = { instanceId, model: "gpt-5.4" };
  const threadId = ThreadId.make("thread:mcp-stop");
  const client: McpInvocationScope = {
    environmentId: EnvironmentId.make("environment:mcp-stop"),
    requestNamespace: "client:mcp-stop",
    thread: undefined,
    client: { sessionId: "mcp-stop", label: "Claude Code", access: "full-access" },
    capabilities: new Set(["orchestration"]),
    issuedAt: 1,
  };

  // A provider whose turns run until they are interrupted.
  const liveAdapter = (cwd: string): ProviderAdapter.ProviderAdapterV2["Service"] => ({
    instanceId,
    driver,
    getCapabilities: () => Effect.succeed(TestProviderCapabilitiesV2),
    planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
    openSession: (input) =>
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const events = yield* Queue.unbounded<ProviderAdapter.ProviderAdapterV2Event>();
        return {
          instanceId,
          driver,
          providerSessionId: input.providerSessionId,
          providerSession: {
            id: input.providerSessionId,
            driver,
            providerInstanceId: instanceId,
            status: "ready",
            cwd,
            model: modelSelection.model,
            capabilities: TestProviderCapabilitiesV2,
            createdAt: now,
            updatedAt: now,
            lastError: null,
          },
          events: Stream.fromQueue(events),
          ensureThread: ({ threadId: appThreadId }) =>
            Effect.succeed({
              id: ProviderThreadId.make(`provider-thread:${appThreadId}`),
              driver,
              providerInstanceId: instanceId,
              providerSessionId: input.providerSessionId,
              appThreadId,
              ownerNodeId: null,
              nativeThreadRef: { driver, nativeId: `native:${appThreadId}`, strength: "strong" },
              nativeConversationHeadRef: null,
              status: "idle",
              firstRunOrdinal: null,
              lastRunOrdinal: null,
              handoffIds: [],
              forkedFrom: null,
              createdAt: now,
              updatedAt: now,
            }),
          resumeThread: ({ providerThread }) => Effect.succeed(providerThread),
          startTurn: (turn) =>
            Queue.offer(events, {
              type: "provider_turn.updated",
              driver,
              providerTurn: {
                id: ProviderTurnId.make(`provider-turn:${turn.attemptId}`),
                providerThreadId: turn.providerThread.id,
                nodeId: turn.rootNodeId,
                runAttemptId: turn.attemptId,
                nativeTurnRef: null,
                ordinal: turn.providerTurnOrdinal,
                status: "running",
                startedAt: now,
                completedAt: null,
              },
            }).pipe(Effect.asVoid),
          steerTurn: () => Effect.die("unused"),
          interruptTurn: () => Effect.void,
          respondToRuntimeRequest: () => Effect.die("unused"),
          readThreadSnapshot: () => Effect.die("unused"),
          rollbackThread: () => Effect.die("unused"),
          forkThread: () => Effect.die("unused"),
        };
      }),
  });

  it.effect.each([
    {
      name: "a running turn",
      queued: false,
      stop: { reason: undefined, message: "Stopped by an agent" },
    },
    {
      name: "a running turn with a queued message",
      queued: true,
      stop: { reason: "Make room", message: "Stopped by an agent: Make room" },
    },
  ])("t3_thread_interrupt stop reports the run it interrupted on $name", ({ queued, stop }) =>
    Effect.gen(function* () {
      const cwd = yield* checkpointWorkspace("mcp-thread-stop");
      const layerAdapters = ProviderAdapterRegistry.layerSingle(liveAdapter(cwd));
      const layerDatabase = SqlitePersistence.layerMemory;
      const layerOrchestrator = ProviderReplayHarness.layerWithRegistry(
        { name: "mcp-thread-stop" },
        layerAdapters,
        { databaseLayer: layerDatabase, runEffectWorker: false },
      );
      const layerThreads = ThreadManagementService.layer.pipe(
        Layer.provideMerge(layerOrchestrator),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(CommandReceiptStore.layer.pipe(Layer.provide(layerDatabase))),
      );
      const layerTest = layerOrchestratorService.pipe(
        Layer.provideMerge(layerThreads),
        Layer.provide(
          Layer.mergeAll(
            NodeServices.layer,
            NodeCrypto.layer,
            layerAdapters,
            ServerSettings.layerTest(),
            Layer.mock(ProviderRegistry.ProviderRegistry)({ getProviders: Effect.succeed([]) }),
            Layer.mock(ProjectService.ProjectService)({ getById: () => Effect.succeedNone }),
            Layer.mock(SecretRequests.SecretRequests)({}),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const service = yield* OrchestratorMcpService.OrchestratorMcpService;
        const send = (text: string, type: "start_immediately" | "queue_after_active") =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`send:${text}`),
            threadId,
            messageId: MessageId.make(`message:${text}`),
            text,
            attachments: [],
            dispatchMode: { type },
            createdBy: "user",
            creationSource: "web",
          });
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId,
          projectId: ProjectId.make("project:mcp-stop"),
          title: "Stop",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        const running = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* send("work", "start_immediately");
        yield* worker.drain();
        yield* Fiber.join(running);
        if (queued) yield* send("later", "queue_after_active");
        const before = yield* orchestrator.getThreadProjection(threadId);
        const runningRun = before.runs.find((run) => run.status === "running")!;
        assert.equal(before.runs.filter((run) => run.status === "queued").length, queued ? 1 : 0);
        // A task the thread delegated, running when the thread is stopped.
        const childRunning = yield* orchestrator.streamDomainEvents.pipe(
          Stream.filter(
            (event) =>
              event.type === "provider-turn.updated" &&
              event.threadId !== threadId &&
              event.payload.status === "running",
          ),
          Stream.take(1),
          Stream.runDrain,
          Effect.forkScoped,
        );
        yield* orchestrator.dispatch({
          type: "delegated_task.request",
          commandId: CommandId.make("delegate"),
          parentThreadId: threadId,
          parentRunId: runningRun.id,
          parentNodeId: runningRun.rootNodeId!,
          task: "child work",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          completionWake: "always",
          createdBy: "agent",
          creationSource: "mcp",
        });
        yield* worker.drain();
        yield* Fiber.join(childRunning);
        const childThreadId = (yield* orchestrator.getThreadProjection(threadId)).subagents[0]!
          .childThreadId!;

        const stopped = yield* service.interruptThread(client, {
          threadId,
          stop: true,
          clientRequestId: "stop",
          ...(stop.reason === undefined ? {} : { reason: stop.reason }),
        });
        assert.deepEqual(stopped, {
          threadId,
          runId: runningRun.id,
          status: "interrupt_requested",
        });
        // An agent's Stop must not read as the user's, on its thread or a task it delegated.
        const interruptMessages = (id: ThreadId) =>
          orchestrator
            .getThreadProjection(id)
            .pipe(
              Effect.map(({ turnItems }) =>
                turnItems.flatMap((item) =>
                  item.type === "run_interrupt_request" ? [item.message] : [],
                ),
              ),
            );
        assert.deepEqual(yield* interruptMessages(threadId), [stop.message]);
        assert.deepEqual(yield* interruptMessages(childThreadId), [stop.message]);
      }).pipe(Effect.provide(layerTest));
    }),
  );
});
