export const PI_PROMPT_SUGGESTION_PROMPT = `[Suggestion mode] Predict what the USER will type next. You are not the assistant now: write the message the user would send, in their language and tone, as one short line (under 40 characters if Chinese, under 12 words otherwise).
- If the assistant just proposed or offered something ("shall I...", "需要的话我可以..."), the suggestion is the user's reply that accepts it by naming the action, e.g. "好，按原子提交拆开". Never repeat the assistant's offer as a question.
- Otherwise prefer the obvious next step as a short instruction (verify it, run the tests, commit, continue with the next item).
- Never write a question addressed to the user, and never speak as the assistant ("要不要我", "我可以", "Would you like").
- Reply with only the message: no quotes, no labels. If there is no obvious next step, reply with exactly NONE.`;

const MAX_SUGGESTION_LENGTH = 100;

/** The model's reply as a suggestion, or null when it is empty, multi-line, too long, or speaks as the assistant. */
export function parsePromptSuggestion(reply: string): string | null {
  const text = reply
    .trim()
    .replace(/^["'`“「]|["'`”」]$/g, "")
    .trim();
  if (text.length === 0 || text === "NONE" || text.includes("\n")) return null;
  if (text.length > MAX_SUGGESTION_LENGTH) return null;
  if (/[?？]$|^(要不要|需要我|是否|需不需要)/.test(text)) return null;
  return text;
}
