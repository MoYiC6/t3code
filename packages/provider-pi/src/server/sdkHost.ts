// @effect-diagnostics nodeBuiltinImport:off - this module runs inside a worker thread and is the Pi SDK boundary.
// @effect-diagnostics globalTimers:off - Pi dialog timeouts are plain promises outside any Effect runtime.
// @effect-diagnostics globalDate:off - Pi message timestamps are built outside any Effect runtime.
import * as NodeCrypto from "node:crypto";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";
import type * as NodeWorkerThreads from "node:worker_threads";

import {
  type AgentSession,
  type AgentSessionRuntime,
  type CreateAgentSessionRuntimeFactory,
  type ExtensionUIContext,
  type InlineExtension,
  type ProjectTrustContext,
  createAgentSessionFromServices,
  createAgentSessionRuntime,
  createAgentSessionServices,
  getAgentDir,
  hasTrustRequiringProjectResources,
  initTheme,
  parseArgs,
  ProjectTrustStore,
  resolveCliModel,
  resolveModelScopeWithDiagnostics,
  SessionManager,
  SettingsManager,
  type Args,
  convertToLlm,
} from "@earendil-works/pi-coding-agent";

import {
  PI_SDK_WORKER_FATAL,
  PI_SDK_WORKER_SHUTDOWN,
  type PiSdkWorkerData,
} from "./sdkProtocol.ts";
import { PI_PROMPT_SUGGESTION_PROMPT, parsePromptSuggestion } from "./promptSuggestion.ts";

type PiRecord = Record<string, unknown>;

interface PiInternals {
  readonly builtInExtensions: InlineExtension[];
  readonly configureHttpDispatcher: (idleTimeoutMs?: number) => void;
  readonly applyHttpProxySettings: (httpProxy: string | undefined) => void;
  readonly killTrackedDetachedChildren: () => void;
  readonly createSessionManager: (
    parsed: Args,
    cwd: string,
    sessionDir: string | undefined,
    settingsManager: SettingsManager,
  ) => Promise<SessionManager>;
  readonly resolveProjectTrusted: (options: {
    cwd: string;
    trustStore: ProjectTrustStore;
    trustOverride: boolean | undefined;
    defaultProjectTrust: unknown;
    extensionsResult: unknown;
    projectTrustContext: ProjectTrustContext;
    onExtensionError?: (message: string) => void;
  }) => Promise<boolean>;
  readonly isLocalPath: (value: string) => boolean;
  readonly resolvePath: (value: string, cwd: string) => string;
  readonly toJsonEvent: (event: unknown) => unknown;
  readonly theme: ExtensionUIContext["theme"];
  readonly ENV_SESSION_DIR: string;
  readonly expandTildePath: (value: string) => string;
  readonly normalizePath: (value: string) => string;
}

// These are the CLI's own startup helpers. The package exports map hides them, and the SDK
// version is pinned, so load them by file to keep the CLI's RPC-mode startup semantics.
async function loadPiInternals(): Promise<PiInternals> {
  const dist = NodePath.dirname(
    NodeURL.fileURLToPath(import.meta.resolve("@earendil-works/pi-coding-agent")),
  );
  const load = (file: string) => import(NodeURL.pathToFileURL(NodePath.join(dist, file)).href);
  const [http, shell, main, trust, paths, jsonEvent, theme, config, extensions] = await Promise.all(
    [
      load("core/http-dispatcher.js"),
      load("utils/shell.js"),
      load("main.js"),
      load("core/project-trust.js"),
      load("utils/paths.js"),
      load("modes/json-event.js"),
      load("modes/interactive/theme/theme.js"),
      load("config.js"),
      load("extensions/index.js"),
    ],
  );
  return {
    builtInExtensions: extensions.builtInExtensions,
    configureHttpDispatcher: http.configureHttpDispatcher,
    applyHttpProxySettings: http.applyHttpProxySettings,
    killTrackedDetachedChildren: shell.killTrackedDetachedChildren,
    createSessionManager: main.createSessionManager,
    resolveProjectTrusted: trust.resolveProjectTrusted,
    isLocalPath: paths.isLocalPath,
    resolvePath: paths.resolvePath,
    toJsonEvent: jsonEvent.toJsonEvent,
    theme: theme.theme,
    ENV_SESSION_DIR: config.ENV_SESSION_DIR,
    expandTildePath: config.expandTildePath,
    normalizePath: paths.normalizePath,
  };
}

/** Drops undefined fields, which Pi's option types reject under exactOptionalPropertyTypes. */
function definedFields<T extends object>(input: T): { [K in keyof T]?: Exclude<T[K], undefined> } {
  return Object.fromEntries(Object.entries(input).filter(([, value]) => value !== undefined)) as {
    [K in keyof T]?: Exclude<T[K], undefined>;
  };
}

function headlessProjectTrustContext(cwd: string): ProjectTrustContext {
  return {
    cwd,
    mode: "rpc",
    hasUI: false,
    ui: {
      select: async () => undefined,
      confirm: async () => false,
      input: async () => undefined,
      notify: () => {},
    },
  } as ProjectTrustContext;
}

function formatDiagnostics(
  diagnostics: ReadonlyArray<{ readonly type: string; readonly message: string }>,
): string {
  return diagnostics.map((d) => `${d.type}: ${d.message}`).join("\n");
}

async function createPiRuntime(
  internals: PiInternals,
  parsed: Args,
  cwd: string,
): Promise<AgentSessionRuntime> {
  const errors = parsed.diagnostics.filter((d) => d.type === "error");
  if (errors.length > 0) throw new Error(formatDiagnostics(errors));
  if (parsed.fork && (parsed.session || parsed.noSession)) {
    throw new Error("--fork cannot be combined with --session or --no-session");
  }

  const agentDir = getAgentDir();
  const startupSettingsManager = SettingsManager.create(cwd, agentDir);
  internals.applyHttpProxySettings(startupSettingsManager.getGlobalSettings().httpProxy);
  internals.configureHttpDispatcher();
  const envSessionDir = process.env[internals.ENV_SESSION_DIR];
  const sessionDir =
    (parsed.sessionDir ? internals.normalizePath(parsed.sessionDir) : undefined) ??
    (envSessionDir ? internals.expandTildePath(envSessionDir) : undefined) ??
    startupSettingsManager.getSessionDir();
  const sessionManager = await internals.createSessionManager(
    parsed,
    cwd,
    sessionDir,
    startupSettingsManager,
  );
  if (parsed.name !== undefined && parsed.name.trim().length > 0) {
    sessionManager.appendSessionInfo(parsed.name.trim());
  }

  const trustStore = new ProjectTrustStore(agentDir);
  const projectTrustByCwd = new Map<string, boolean>();
  const resolveCliPaths = (paths: ReadonlyArray<string> | undefined) =>
    paths?.map((value) =>
      internals.isLocalPath(value) ? internals.resolvePath(value, cwd) : value,
    );

  const createRuntime: CreateAgentSessionRuntimeFactory = async ({
    cwd: runtimeCwd,
    agentDir: runtimeAgentDir,
    sessionManager: runtimeSessionManager,
    sessionStartEvent,
  }) => {
    const trustDiagnostics: Array<{ type: "warning"; message: string }> = [];
    const cachedTrust = projectTrustByCwd.get(runtimeCwd);
    const needsTrust = hasTrustRequiringProjectResources(runtimeCwd);
    const resolveTrust =
      parsed.projectTrustOverride === undefined && cachedTrust === undefined && needsTrust;
    const projectTrusted = resolveTrust
      ? false
      : (cachedTrust ?? parsed.projectTrustOverride ?? trustStore.get(runtimeCwd) ?? !needsTrust);
    const services = await createAgentSessionServices({
      cwd: runtimeCwd,
      agentDir: runtimeAgentDir,
      settingsManager: SettingsManager.create(runtimeCwd, runtimeAgentDir, { projectTrusted }),
      modelRuntimeSignal: AbortSignal.timeout(15_000),
      extensionFlagValues: parsed.unknownFlags,
      ...(resolveTrust
        ? {
            resourceLoaderReloadOptions: {
              resolveProjectTrust: async ({ extensionsResult }) => {
                const trusted = await internals.resolveProjectTrusted({
                  cwd: runtimeCwd,
                  trustStore,
                  trustOverride: parsed.projectTrustOverride,
                  defaultProjectTrust: startupSettingsManager.getDefaultProjectTrust(),
                  extensionsResult,
                  projectTrustContext: headlessProjectTrustContext(runtimeCwd),
                  onExtensionError: (message) =>
                    trustDiagnostics.push({ type: "warning", message }),
                });
                projectTrustByCwd.set(runtimeCwd, trusted);
                return trusted;
              },
            },
          }
        : {}),
      resourceLoaderOptions: definedFields({
        packageCommandOutput: "inherit" as const,
        additionalExtensionPaths: resolveCliPaths(parsed.extensions),
        additionalSkillPaths: resolveCliPaths(parsed.skills),
        additionalPromptTemplatePaths: resolveCliPaths(parsed.promptTemplates),
        additionalThemePaths: resolveCliPaths(parsed.themes),
        noExtensions: parsed.noExtensions,
        disabledBuiltinExtensions: parsed.noMcp ? ["mcp"] : undefined,
        noSkills: parsed.noSkills,
        noPromptTemplates: parsed.noPromptTemplates,
        noThemes: parsed.noThemes,
        noContextFiles: parsed.noContextFiles,
        systemPrompt: parsed.systemPrompt,
        appendSystemPrompt: parsed.appendSystemPrompt,
        extensionFactories: [...internals.builtInExtensions],
      }),
    });
    const { settingsManager, modelRuntime, resourceLoader } = services;
    const extensions = resourceLoader.getExtensions();
    const diagnostics = [
      ...trustDiagnostics,
      ...services.diagnostics,
      ...extensions.errors.map(({ path, error }) => ({
        type: "error" as const,
        message: `Failed to load extension "${path}": ${error}`,
      })),
    ];

    const modelPatterns = parsed.models ?? settingsManager.getEnabledModels();
    const scope =
      modelPatterns && modelPatterns.length > 0
        ? await resolveModelScopeWithDiagnostics(modelPatterns, modelRuntime, {
            signal: AbortSignal.timeout(15_000),
          })
        : { scopedModels: [], diagnostics: [] };
    diagnostics.push(...scope.diagnostics);

    let model = undefined as Parameters<typeof createAgentSessionFromServices>[0]["model"];
    let thinkingLevel = parsed.thinking;
    let thinkingFromModel = false;
    if (parsed.provider && !parsed.model) {
      diagnostics.push({ type: "error", message: "--provider requires --model" });
    }
    if (parsed.model) {
      const resolved = resolveCliModel({
        ...definedFields({
          cliProvider: parsed.provider,
          cliModel: parsed.model,
          cliThinking: parsed.thinking,
        }),
        inlineApiKey: Boolean(parsed.apiKey),
        modelRuntime,
      });
      if (resolved.warning) diagnostics.push({ type: "warning", message: resolved.warning });
      if (resolved.error) diagnostics.push({ type: "error", message: resolved.error });
      if (resolved.model) {
        model = resolved.model;
        if (!parsed.thinking && resolved.thinkingLevel) {
          thinkingLevel = resolved.thinkingLevel;
          thinkingFromModel = true;
        }
      }
    }
    const hasExistingSession = runtimeSessionManager.buildSessionContext().messages.length > 0;
    if (!model && scope.scopedModels.length > 0 && !hasExistingSession) {
      const savedProvider = settingsManager.getDefaultProvider();
      const savedModelId = settingsManager.getDefaultModel();
      const saved =
        savedProvider && savedModelId
          ? modelRuntime.getModel(savedProvider, savedModelId)
          : undefined;
      const chosen =
        (saved &&
          scope.scopedModels.find(
            (scoped) => scoped.model.provider === saved.provider && scoped.model.id === saved.id,
          )) ||
        scope.scopedModels[0];
      if (chosen) {
        model = chosen.model;
        if (!parsed.thinking && chosen.thinkingLevel) thinkingLevel = chosen.thinkingLevel;
      }
    }
    if (parsed.apiKey) {
      if (model) await modelRuntime.setRuntimeApiKey(model.provider, parsed.apiKey);
      else diagnostics.push({ type: "error", message: "--api-key requires a model" });
    }

    const created = await createAgentSessionFromServices({
      services,
      sessionManager: runtimeSessionManager,
      ...definedFields({
        sessionStartEvent,
        model,
        thinkingLevel,
        tools: parsed.tools ? [...parsed.tools] : undefined,
        excludeTools: parsed.excludeTools ? [...parsed.excludeTools] : undefined,
        noTools: parsed.noTools
          ? ("all" as const)
          : parsed.noBuiltinTools
            ? ("builtin" as const)
            : undefined,
      }),
      scopedModels: scope.scopedModels.map((scoped) =>
        definedFields({ model: scoped.model, thinkingLevel: scoped.thinkingLevel }),
      ) as Array<{ model: NonNullable<typeof model> }>,
    });
    if (created.session.model && (parsed.thinking !== undefined || thinkingFromModel)) {
      created.session.setThinkingLevel(created.session.thinkingLevel);
    }
    if (created.modelFallbackMessage && created.session.model) {
      diagnostics.push({ type: "warning", message: created.modelFallbackMessage });
    }
    initTheme(settingsManager.getTheme(), false);
    return { ...created, services, diagnostics };
  };

  const runtime = await createAgentSessionRuntime(createRuntime, {
    cwd: sessionManager.getCwd(),
    agentDir,
    sessionManager,
  });
  internals.applyHttpProxySettings(runtime.services.settingsManager.getGlobalSettings().httpProxy);
  internals.configureHttpDispatcher(runtime.services.settingsManager.getHttpIdleTimeoutMs());
  const startupErrors = runtime.diagnostics.filter((d) => d.type === "error");
  if (startupErrors.length > 0) {
    await runtime.dispose();
    throw new Error(formatDiagnostics(startupErrors));
  }
  if (!runtime.session.model) {
    await runtime.dispose();
    throw new Error("No models available. Log in to a provider with `pi` or configure an API key.");
  }
  return runtime;
}

interface PendingUiRequest {
  readonly resolve: (response: PiRecord) => void;
}

/** Serves one Pi session over the worker port with the same command and event records as `pi --mode rpc`. */
export async function runPiSdkHost(
  port: NodeWorkerThreads.MessagePort,
  data: PiSdkWorkerData,
): Promise<void> {
  const output = (record: unknown) => port.postMessage(JSON.stringify(record));
  // Worker threads share the process cwd; resolve relative paths against the session's.
  process.cwd = () => data.cwd;
  process.env["PI_CODING_AGENT"] = "true";
  process.env["AI_AGENT"] = "pi";
  process.emitWarning = () => {};

  const internals = await loadPiInternals();
  const parsed = parseArgs([...data.args]);
  if (parsed.offline || process.env["PI_OFFLINE"] === "1") {
    process.env["PI_OFFLINE"] = "1";
    process.env["PI_SKIP_VERSION_CHECK"] = "1";
  }

  let runtime: AgentSessionRuntime;
  try {
    runtime = await createPiRuntime(internals, parsed, data.cwd);
  } catch (cause) {
    output({ type: PI_SDK_WORKER_FATAL, message: errorMessage(cause) });
    process.exit(1);
  }

  let session: AgentSession = runtime.session;
  let unsubscribe: (() => void) | undefined;
  let shuttingDown = false;
  const pendingUi = new Map<string, PendingUiRequest>();

  const success = (id: unknown, command: string, result?: unknown): PiRecord =>
    result === undefined
      ? { id, type: "response", command, success: true }
      : { id, type: "response", command, success: true, data: result };
  const failure = (id: unknown, command: string, message: string): PiRecord => ({
    id,
    type: "response",
    command,
    success: false,
    error: message,
  });

  function dialog<T>(
    opts: { signal?: AbortSignal; timeout?: number } | undefined,
    fallback: T,
    request: PiRecord,
    parse: (response: PiRecord) => T,
  ): Promise<T> {
    if (opts?.signal?.aborted) return Promise.resolve(fallback);
    const id = NodeCrypto.randomUUID();
    return new Promise((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const cleanup = () => {
        if (timer) clearTimeout(timer);
        opts?.signal?.removeEventListener("abort", onAbort);
        pendingUi.delete(id);
      };
      const onAbort = () => {
        cleanup();
        resolve(fallback);
      };
      opts?.signal?.addEventListener("abort", onAbort, { once: true });
      if (opts?.timeout) {
        timer = setTimeout(() => {
          cleanup();
          resolve(fallback);
        }, opts.timeout);
      }
      pendingUi.set(id, {
        resolve: (response) => {
          cleanup();
          resolve(parse(response));
        },
      });
      output({ type: "extension_ui_request", id, ...request });
    });
  }

  const notify = (request: PiRecord) =>
    output({ type: "extension_ui_request", id: NodeCrypto.randomUUID(), ...request });
  const valueOf = (response: PiRecord) =>
    response["cancelled"] === true ? undefined : (response["value"] as string | undefined);

  const uiContext: ExtensionUIContext = {
    select: (title, options, opts) =>
      dialog(
        opts,
        undefined,
        { method: "select", title, options, timeout: opts?.timeout },
        valueOf,
      ),
    confirm: (title, message, opts) =>
      dialog(opts, false, { method: "confirm", title, message, timeout: opts?.timeout }, (r) =>
        r["cancelled"] === true ? false : r["confirmed"] === true,
      ),
    input: (title, placeholder, opts) =>
      dialog(
        opts,
        undefined,
        { method: "input", title, placeholder, timeout: opts?.timeout },
        valueOf,
      ),
    editor: (title, prefill) =>
      dialog(undefined, undefined, { method: "editor", title, prefill }, valueOf),
    notify: (message, type) => notify({ method: "notify", message, notifyType: type }),
    onTerminalInput: () => () => {},
    setStatus: (key, text) => notify({ method: "setStatus", statusKey: key, statusText: text }),
    setWorkingMessage: () => {},
    setWorkingVisible: () => {},
    setWorkingIndicator: () => {},
    setHiddenThinkingLabel: () => {},
    setWidget: (key, content, options) => {
      if (content === undefined || Array.isArray(content)) {
        notify({
          method: "setWidget",
          widgetKey: key,
          widgetLines: content,
          widgetPlacement: options?.placement,
        });
      }
    },
    setFooter: () => {},
    setHeader: () => {},
    setTitle: (title) => notify({ method: "setTitle", title }),
    custom: async () => undefined as never,
    pasteToEditor: (text) => notify({ method: "set_editor_text", text }),
    setEditorText: (text) => notify({ method: "set_editor_text", text }),
    getEditorText: () => "",
    addAutocompleteProvider: () => {},
    setEditorComponent: () => {},
    getEditorComponent: () => undefined,
    get theme() {
      return internals.theme;
    },
    getAllThemes: () => [],
    getTheme: () => undefined,
    setTheme: () => ({ success: false, error: "Theme switching is not supported in T3 Code" }),
    getToolsExpanded: () => false,
    setToolsExpanded: () => {},
  };

  const shutdown = async (exitCode = 0) => {
    if (shuttingDown) return;
    shuttingDown = true;
    unsubscribe?.();
    await runtime.dispose().catch(() => {});
    internals.killTrackedDetachedChildren();
    process.exit(exitCode);
  };

  const rebindSession = async () => {
    session = runtime.session;
    // Subscribe before binding so events from session_start handlers reach T3.
    unsubscribe?.();
    unsubscribe = session.subscribe((event) => output(internals.toJsonEvent(event)));
    await session.bindExtensions({
      uiContext,
      mode: "rpc",
      commandContextActions: {
        waitForIdle: () => session.waitForIdle(),
        newSession: async (options) => runtime.newSession(options),
        fork: async (entryId, forkOptions) => {
          const result = await runtime.fork(entryId, forkOptions);
          return { cancelled: result.cancelled };
        },
        navigateTree: async (targetId, options) => {
          const result = await session.navigateTree(targetId, definedFields({ ...options }));
          return { cancelled: result.cancelled };
        },
        switchSession: async (sessionPath, options) => runtime.switchSession(sessionPath, options),
        reload: async () => {
          await session.reload();
        },
      },
      shutdownHandler: () => {
        setImmediate(() => {
          if (session.isIdle) void shutdown();
        });
      },
      onError: (err) =>
        output({
          type: "extension_error",
          extensionPath: err.extensionPath,
          event: err.event,
          error: err.error,
        }),
    });
  };
  runtime.setRebindSession(rebindSession);
  await rebindSession();

  if (!parsed.offline) {
    void runtime.services.modelRuntime
      .refresh({ signal: AbortSignal.timeout(15_000) })
      .catch(() => {});
  }

  const handleCommand = async (command: PiRecord): Promise<PiRecord | undefined> => {
    const id = command["id"];
    const type = String(command["type"]);
    switch (type) {
      case "prompt": {
        let preflightSucceeded = false;
        void session
          .prompt(command["message"] as string, {
            images: command["images"] as never,
            streamingBehavior: command["streamingBehavior"] as never,
            source: "rpc",
            preflightResult: (disposition) => {
              preflightSucceeded = true;
              output(success(id, "prompt", { disposition }));
            },
          })
          .catch((cause: unknown) => {
            if (!preflightSucceeded) output(failure(id, "prompt", errorMessage(cause)));
          });
        return undefined;
      }
      case "steer": {
        const disposition = await session.steer(
          command["message"] as string,
          command["images"] as never,
          { source: "rpc" },
        );
        return success(id, type, { disposition });
      }
      case "follow_up": {
        const disposition = await session.followUp(
          command["message"] as string,
          command["images"] as never,
          { source: "rpc" },
        );
        return success(id, type, { disposition });
      }
      case "abort":
        await session.abort();
        return success(id, type);
      case "clear_queue":
        return success(id, type, session.clearQueue());
      case "new_session": {
        const parentSession = command["parentSession"] as string | undefined;
        return success(
          id,
          type,
          await runtime.newSession(parentSession ? { parentSession } : undefined),
        );
      }
      case "get_state":
        return success(id, type, {
          model: session.model,
          thinkingLevel: session.thinkingLevel,
          isStreaming: session.isStreaming,
          isCompacting: session.isCompacting,
          steeringMode: session.steeringMode,
          followUpMode: session.followUpMode,
          sessionFile: session.sessionFile,
          sessionId: session.sessionId,
          sessionName: session.sessionName,
          autoCompactionEnabled: session.autoCompactionEnabled,
          messageCount: session.messages.length,
          pendingMessageCount: session.pendingMessageCount,
        });
      case "set_model": {
        const model = session.modelRuntime
          .getAvailableSnapshot()
          .find((m) => m.provider === command["provider"] && m.id === command["modelId"]);
        if (!model) {
          return failure(
            id,
            type,
            `Model not found: ${String(command["provider"])}/${String(command["modelId"])}`,
          );
        }
        await session.setModel(model);
        return success(id, type, model);
      }
      case "get_available_models":
        return success(id, type, { models: session.modelRuntime.getAvailableSnapshot() });
      case "set_thinking_level":
        session.setThinkingLevel(command["level"] as never);
        return success(id, type);
      case "compact":
        return success(
          id,
          type,
          await session.compact(command["customInstructions"] as string | undefined),
        );
      case "get_session_stats":
        return success(id, type, session.getSessionStats());
      case "switch_session":
        return success(id, type, await runtime.switchSession(command["sessionPath"] as string));
      case "fork": {
        const result = await runtime.fork(command["entryId"] as string);
        return success(id, type, { text: result.selectedText, cancelled: result.cancelled });
      }
      case "get_entries": {
        const sessionManager = session.sessionManager;
        let entries = sessionManager.getEntries();
        const since = command["since"];
        if (since !== undefined) {
          const index = entries.findIndex((entry) => entry.id === since);
          if (index === -1) return failure(id, type, `Entry not found: ${String(since)}`);
          entries = entries.slice(index + 1);
        }
        return success(id, type, { entries, leafId: sessionManager.getLeafId() });
      }
      case "get_last_assistant_text":
        return success(id, type, { text: session.getLastAssistantText() });
      case "set_session_name": {
        const name = String(command["name"] ?? "").trim();
        if (!name) return failure(id, type, "Session name cannot be empty");
        session.setSessionName(name);
        return success(id, type);
      }
      case "get_messages":
        return success(id, type, { messages: session.messages });
      case "sample_prompt_suggestion": {
        const model = session.model;
        if (!model || !session.isIdle) return success(id, type, { text: null });
        const level = session.thinkingLevel;
        // Same system prompt, history and thinking level as the main session, so the request reuses its prompt cache.
        const answer = await session.modelRuntime
          .streamSimple(
            model,
            {
              systemPrompt: session.systemPrompt,
              messages: convertToLlm([
                ...session.messages,
                {
                  role: "user",
                  content: [{ type: "text", text: PI_PROMPT_SUGGESTION_PROMPT }],
                  timestamp: Date.now(),
                },
              ]),
            },
            {
              ...(model.reasoning && level !== "off" ? { reasoning: level } : {}),
              maxTokens: 2000,
              sessionId: session.sessionId,
              signal: AbortSignal.timeout(60_000),
            },
          )
          .result();
        if (answer.stopReason !== "stop") return success(id, type, { text: null });
        const reply = answer.content
          .map((part) => (part.type === "text" ? part.text : ""))
          .join("");
        return success(id, type, { text: parsePromptSuggestion(reply) });
      }
      case "get_commands": {
        const commands: PiRecord[] = [];
        for (const registered of session.extensionRunner.getRegisteredCommands()) {
          commands.push({
            name: registered.invocationName,
            description: registered.description,
            source: "extension",
            sourceInfo: registered.sourceInfo,
          });
        }
        for (const template of session.promptTemplates) {
          commands.push({
            name: template.name,
            description: template.description,
            source: "prompt",
            sourceInfo: template.sourceInfo,
          });
        }
        for (const skill of session.resourceLoader.getSkills().skills) {
          commands.push({
            name: `skill:${skill.name}`,
            description: skill.description,
            source: "skill",
            sourceInfo: skill.sourceInfo,
          });
        }
        return success(id, type, { commands });
      }
      default:
        return failure(id, type, `Unknown command: ${type}`);
    }
  };

  port.on("message", (message: unknown) => {
    if (typeof message !== "string") return;
    let record: PiRecord;
    try {
      record = JSON.parse(message) as PiRecord;
    } catch (cause) {
      output(failure(undefined, "parse", `Failed to parse command: ${errorMessage(cause)}`));
      return;
    }
    if (record["type"] === PI_SDK_WORKER_SHUTDOWN) {
      void shutdown();
      return;
    }
    if (record["type"] === "extension_ui_response") {
      const pending = pendingUi.get(String(record["id"]));
      if (pending) {
        pendingUi.delete(String(record["id"]));
        pending.resolve(record);
      }
      return;
    }
    void handleCommand(record).then(
      (response) => {
        if (response) output(response);
      },
      (cause: unknown) =>
        output(failure(record["id"], String(record["type"]), errorMessage(cause))),
    );
  });
}

function errorMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}
