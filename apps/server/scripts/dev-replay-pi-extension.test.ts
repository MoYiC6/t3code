import type { AssistantMessage, Message } from "@earendil-works/pi-ai";
import { describe, expect, it } from "vite-plus/test";

import { createReplayScript, SCENARIOS } from "./dev-replay-pi-extension.ts";

const user = (text: string): Message => ({ role: "user", content: text, timestamp: 0 });

/** Plays one turn the way Pi's agent loop does: tool results go back until the model stops. */
function playTurn(
  script: ReturnType<typeof createReplayScript>,
  scenarioId: string,
  messages: Array<Message>,
  answer = "Strict schemas",
): ReadonlyArray<AssistantMessage> {
  const replies: Array<AssistantMessage> = [];
  for (let call = 0; call < 10; call++) {
    const reply = script.respond(messages, scenarioId);
    replies.push(reply);
    messages.push(reply);
    if (reply.stopReason !== "toolUse") return replies;
    for (const block of reply.content) {
      if (block.type !== "toolCall") continue;
      const text = block.name === "replay_question" ? answer : script.takeResult(block.id).text;
      messages.push({
        role: "toolResult",
        toolCallId: block.id,
        toolName: block.name,
        content: [{ type: "text", text }],
        isError: false,
        timestamp: 0,
      });
    }
  }
  throw new Error(`${scenarioId} did not stop`);
}

const finalText = (replies: ReadonlyArray<AssistantMessage>) =>
  replies
    .at(-1)
    ?.content.flatMap((block) => (block.type === "text" ? [block.text] : []))
    .join("");

describe("dev replay extension", () => {
  it.each(SCENARIOS)("$id ends its turn with text", ({ id }) => {
    const replies = playTurn(createReplayScript(), id, [user("go")]);
    expect(replies.at(-1)?.stopReason).toBe("stop");
    expect(finalText(replies)?.length).toBeGreaterThan(0);
  });

  it("gives each tool call its recorded result once", () => {
    const script = createReplayScript();
    const [first] = playTurn(script, "showcase", [user("go")]);
    const call = first?.content.find((block) => block.type === "toolCall");
    expect(call?.type === "toolCall" && call.name).toBe("read");
    // playTurn already took it; a repeated call gets the neutral fallback.
    expect(script.takeResult(call?.type === "toolCall" ? call.id : "").text).toBe("ok");
  });

  it("uses new tool call ids when a turn replays", () => {
    const script = createReplayScript();
    const messages = [user("go")];
    const ids = (replies: ReadonlyArray<AssistantMessage>) =>
      replies.flatMap((reply) =>
        reply.content.flatMap((block) => (block.type === "toolCall" ? [block.id] : [])),
      );
    const first = ids(playTurn(script, "showcase", messages));
    messages.push(user("again"));
    const second = ids(playTurn(script, "showcase", messages));
    expect(second).toHaveLength(first.length);
    expect(second.some((id) => first.includes(id))).toBe(false);
  });

  it("numbers multi-turn replies by prompt", () => {
    const script = createReplayScript();
    const messages = [user("one")];
    playTurn(script, "multi-turn", messages);
    messages.push(user("two"));
    expect(finalText(playTurn(script, "multi-turn", messages))).toBe("Turn 2 complete.");
  });

  it("repeats the answer to its question", () => {
    const replies = playTurn(createReplayScript(), "question", [user("go")], "UI flexibility");
    expect(finalText(replies)).toContain("You chose: UI flexibility.");
  });
});
