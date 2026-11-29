import { describe, expect, it } from "@effect/vitest";

import { parsePromptSuggestion } from "./promptSuggestion.ts";

describe("parsePromptSuggestion", () => {
  it("keeps one short line without surrounding quotes", () => {
    expect(parsePromptSuggestion('  "好，按原子提交拆开"  ')).toBe("好，按原子提交拆开");
    expect(parsePromptSuggestion("run the tests")).toBe("run the tests");
  });

  it.each([
    ["empty", "  "],
    ["none", "NONE"],
    ["multi-line", "first\nsecond"],
    ["too long", "x".repeat(101)],
    ["a question", "要提交吗？"],
    ["the assistant's voice", "要不要我先跑测试"],
  ])("drops %s replies", (_label, reply) => {
    expect(parsePromptSuggestion(reply)).toBeNull();
  });
});
