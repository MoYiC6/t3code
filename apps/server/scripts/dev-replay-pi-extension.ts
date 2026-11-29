// @effect-diagnostics globalTimers:off globalDate:off - a Pi extension runs outside any Effect runtime.
/**
 * A free model for dev servers. Pi loads this extension in the Replay (dev) instance, which
 * registers the `t3-replay` provider: each scenario is a model, and each model call plays
 * the next scripted step, so the real Pi adapter, orchestration, and UI run without a paid model.
 * Scripted calls of read, bash, edit, and write return their recorded results and touch nothing.
 */
import {
  fauxAssistantMessage,
  fauxProvider,
  fauxText,
  fauxThinking,
  fauxToolCall,
  type AssistantMessage,
  type FauxContentBlock,
  type JsonObject,
  type Message,
} from "@earendil-works/pi-ai";
import type { ExtensionAPI } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

export const REPLAY_PROVIDER = "t3-replay";

interface ToolResult {
  readonly text: string;
  readonly details?: Record<string, unknown>;
  /** Lines a bash call streams before it finishes. */
  readonly streamed?: ReadonlyArray<string>;
}

interface ScriptedCall {
  readonly name: "read" | "bash" | "edit" | "write" | "replay_question";
  readonly args: JsonObject;
  readonly result?: ToolResult;
}

/** One model call: what the assistant says, then the tools it calls. Calls continue the turn. */
interface Step {
  readonly thinking?: string;
  readonly text?: string;
  readonly calls?: ReadonlyArray<ScriptedCall>;
}

interface StepContext {
  /** Zero-based index of the user prompt being answered. */
  readonly turn: number;
  /** The text of the last tool result, such as the answer to a question. */
  readonly lastToolResult: string | undefined;
}

interface Scenario {
  readonly id: string;
  readonly name: string;
  /** The steps of one turn; every prompt plays them again. */
  readonly steps: (context: StepContext) => ReadonlyArray<Step>;
}

const unifiedPatch = (path: string, oldText: string, newText: string) =>
  [
    `--- a/${path}`,
    `+++ b/${path}`,
    `@@ -1,${oldText.split("\n").length} +1,${newText.split("\n").length} @@`,
    ...oldText.split("\n").map((line) => `-${line}`),
    ...newText.split("\n").map((line) => `+${line}`),
  ].join("\n");

const editCall = (path: string, oldText: string, newText: string): ScriptedCall => ({
  name: "edit",
  args: { path, edits: [{ oldText, newText }] },
  result: {
    text: `Successfully replaced 1 block in ${path}.`,
    details: { patch: unifiedPatch(path, oldText, newText) },
  },
});

const bashCall = (command: string, output: string, streamed?: ReadonlyArray<string>) =>
  ({
    name: "bash",
    args: { command },
    result: { text: output, details: { exitCode: 0 }, ...(streamed ? { streamed } : {}) },
  }) satisfies ScriptedCall;

const SUM = "export function sum(a: number, b: number) {\n  return a + b;\n}";
const SUM_AND_CLAMP = `${SUM}\n\nexport function clamp(value: number, min: number, max: number) {\n  return Math.min(Math.max(value, min), max);\n}`;
const TEST_OUTPUT =
  " ✓ src/math.test.ts (12 tests) 14ms\n\n Test Files  1 passed (1)\n      Tests  12 passed (12)";

const LONG_PARAGRAPH =
  "The replay streams this paragraph again and again so a client can measure a turn that keeps working. Nothing here calls a model, reads a file, or runs a command. ";

export const SCENARIOS: ReadonlyArray<Scenario> = [
  {
    id: "showcase",
    name: "Showcase",
    steps: () => [
      {
        thinking:
          "The user wants a short tour. I will read the manifest, add a small helper, run the tests, and then summarize with some markdown.",
        calls: [
          {
            name: "read",
            args: { path: "package.json" },
            result: { text: '{\n  "name": "demo",\n  "scripts": { "test": "vp test run" }\n}' },
          },
        ],
      },
      {
        text: "The project has a single math module. I will add a `clamp` helper beside `sum`.",
        calls: [editCall("src/math.ts", SUM, SUM_AND_CLAMP)],
      },
      { calls: [bashCall("vp test run", TEST_OUTPUT)] },
      {
        text: [
          "## Done",
          "",
          "I added `clamp` next to `sum` and the tests pass.",
          "",
          "- Reads the manifest first",
          "- Asks before it writes",
          "- Streams a terminal result",
          "",
          "```ts",
          "clamp(12, 0, 10); // 10",
          "clamp(-3, 0, 10); // 0",
          "```",
          "",
          "| Step | Tool |",
          "| --- | --- |",
          "| Read | `read` |",
          "| Edit | `edit` |",
          "| Test | `bash` |",
        ].join("\n"),
      },
    ],
  },
  {
    id: "approval",
    name: "Write approval",
    steps: () => [
      {
        text: "I will write the probe file.",
        calls: [
          {
            name: "write",
            args: { path: ".replay-probe.txt", content: "dev replay approval fixture\n" },
            result: { text: "Successfully wrote 28 bytes to .replay-probe.txt" },
          },
        ],
      },
      { text: "Wrote `.replay-probe.txt`." },
    ],
  },
  {
    id: "question",
    name: "Question",
    steps: ({ lastToolResult }) => [
      {
        text: "One question before I start.",
        calls: [
          {
            name: "replay_question",
            args: {
              question: "Should this fixture prefer strict schemas or UI flexibility?",
              options: ["Strict schemas", "UI flexibility"],
            },
          },
        ],
      },
      { text: `You chose: ${lastToolResult ?? "nothing"}. Question fixture complete.` },
    ],
  },
  {
    id: "multi-turn",
    name: "Multi turn",
    steps: ({ turn }) => [{ text: `Turn ${turn + 1} complete.` }],
  },
  {
    id: "command-output",
    name: "Command output",
    steps: () => {
      const lines = Array.from({ length: 12 }, (_, index) => `line ${index + 1}: building chunk`);
      return [
        { calls: [bashCall("vp run build", `${lines.join("\n")}\nbuild finished`, lines)] },
        { text: "The build finished." },
      ];
    },
  },
  // scripts/metrics/web/client-metrics.ts: a heavy timeline that seeds fast, and a turn that streams for minutes.
  {
    id: "bench-heavy",
    name: "Heavy turn",
    steps: () => {
      const modules = Array.from({ length: 6 }, (_, index) => `src/module${index}.ts`);
      return [
        {
          thinking: "Reading the modules, then editing them and running the checks.",
          calls: modules.map((path) => ({
            name: "read",
            args: { path },
            result: { text: `export const value = ${path.length};\n` },
          })),
        },
        {
          text: "Updating the helpers.",
          calls: modules.map((path) =>
            editCall(path, `export const value = ${path.length};`, `export const value = 0;`),
          ),
        },
        { calls: [bashCall("vp run check", TEST_OUTPUT)] },
        { text: `## Summary\n\n${modules.map((path) => `- Updated \`${path}\``).join("\n")}` },
      ];
    },
  },
  {
    id: "bench-stream",
    name: "Long stream",
    steps: () => [{ text: LONG_PARAGRAPH.repeat(400) }],
  },
];

const messageText = (message: Message | undefined): string | undefined => {
  if (message === undefined || !Array.isArray(message.content)) return undefined;
  return message.content.flatMap((block) => (block.type === "text" ? [block.text] : [])).join("\n");
};

/** Picks the step from the transcript: assistant calls since the last user prompt. */
function stepFor(messages: ReadonlyArray<Message>) {
  let lastUser = -1;
  let turn = -1;
  messages.forEach((message, index) => {
    if (message.role === "user") {
      lastUser = index;
      turn += 1;
    }
  });
  const sinceUser = messages.slice(lastUser + 1);
  const lastToolResult = [...sinceUser].reverse().find((message) => message.role === "toolResult");
  return {
    turn: Math.max(turn, 0),
    stepIndex: sinceUser.filter((message) => message.role === "assistant").length,
    lastToolResult: messageText(lastToolResult),
  };
}

/** Answers model calls from the scenarios and keeps each scripted call's result for its tool. */
export function createReplayScript() {
  const results = new Map<string, ToolResult>();
  let nextCallId = 0;

  const respond = (messages: ReadonlyArray<Message>, modelId: string): AssistantMessage => {
    const scenario = SCENARIOS.find((candidate) => candidate.id === modelId) ?? SCENARIOS[0]!;
    const { turn, stepIndex, lastToolResult } = stepFor(messages);
    const step = scenario.steps({ turn, lastToolResult })[stepIndex];
    if (step === undefined) return fauxAssistantMessage("");
    const blocks: Array<FauxContentBlock> = [];
    if (step.thinking !== undefined) blocks.push(fauxThinking(step.thinking));
    if (step.text !== undefined) blocks.push(fauxText(step.text));
    for (const call of step.calls ?? []) {
      // Unique per call, so a replayed turn adds new rows instead of updating earlier ones.
      const id = `replay-${Date.now().toString(36)}-${nextCallId++}`;
      if (call.result !== undefined) results.set(id, call.result);
      blocks.push(fauxToolCall(call.name, call.args, { id }));
    }
    return fauxAssistantMessage(blocks, {
      stopReason: (step.calls?.length ?? 0) > 0 ? "toolUse" : "stop",
    });
  };

  const takeResult = (toolCallId: string): ToolResult => {
    const result = results.get(toolCallId) ?? { text: "ok" };
    results.delete(toolCallId);
    return result;
  };

  return { respond, takeResult };
}

export default function devReplay(pi: ExtensionAPI) {
  const script = createReplayScript();

  const faux = fauxProvider({
    provider: REPLAY_PROVIDER,
    tokensPerSecond: 60,
    models: SCENARIOS.map((scenario) => ({ id: scenario.id, name: scenario.name })),
  });
  // Faux plays a queue of responses. Each step re-queues itself, and the spare copies cover
  // calls that start before an earlier one resolves, so every call stays scripted.
  const step = (
    context: { messages: Message[] },
    _options: unknown,
    _state: unknown,
    model: { id: string },
  ) => {
    faux.appendResponses([step]);
    return script.respond(context.messages, model.id);
  };
  faux.setResponses(Array.from({ length: 8 }, () => step));
  pi.registerProvider(faux.provider);

  const recorded = async (
    toolCallId: string,
    signal: AbortSignal | undefined,
    onUpdate:
      | ((partial: { content: Array<{ type: "text"; text: string }>; details: undefined }) => void)
      | undefined,
  ) => {
    const result = script.takeResult(toolCallId);
    const streamed: Array<string> = [];
    for (const line of result.streamed ?? []) {
      await new Promise((resolve) => setTimeout(resolve, 120));
      if (signal?.aborted) break;
      streamed.push(line);
      onUpdate?.({ content: [{ type: "text", text: streamed.join("\n") }], details: undefined });
    }
    return {
      content: [{ type: "text" as const, text: result.text }],
      details: result.details ?? {},
    };
  };

  const loose = (properties: Parameters<typeof Type.Object>[0]) =>
    Type.Object(properties, { additionalProperties: true });

  for (const [name, parameters] of [
    ["read", loose({ path: Type.String() })],
    ["bash", loose({ command: Type.String() })],
    ["edit", loose({ path: Type.String() })],
    ["write", loose({ path: Type.String(), content: Type.String() })],
  ] as const) {
    pi.registerTool({
      name,
      label: `${name} (replay)`,
      description: `Replays a recorded ${name} result without touching the workspace.`,
      parameters,
      execute: (toolCallId, _params, signal, onUpdate) => recorded(toolCallId, signal, onUpdate),
    });
  }

  pi.registerTool({
    name: "replay_question",
    label: "Question (replay)",
    description: "Asks the user a multiple-choice question.",
    parameters: Type.Object({ question: Type.String(), options: Type.Array(Type.String()) }),
    execute: async (_toolCallId, params, signal, _onUpdate, ctx) => {
      const answer = await ctx.ui.select(params.question, params.options, signal ? { signal } : {});
      return { content: [{ type: "text", text: answer ?? "no answer" }], details: {} };
    },
  });
}
