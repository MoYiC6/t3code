import { assert, describe, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";

import { backgroundWorkNotification } from "./notification.ts";

const childThreadId = ThreadId.make("thread:child");

describe("backgroundWorkNotification", () => {
  it("names one piece of work and the thread of a subagent", () => {
    assert.deepEqual(
      backgroundWorkNotification([
        {
          kind: "subagent",
          label: "Review src/math.ts",
          outcome: "completed",
          childThreadId,
        },
      ]),
      {
        source: { kind: "subagent", childThreadId },
        outcome: "completed",
        summary: 'Subagent "Review src/math.ts" finished',
      },
    );
    assert.equal(
      backgroundWorkNotification([
        { kind: "command", label: "npm test\nnpm run lint", outcome: "failed", exitCode: 1 },
      ]).summary,
      'Command "npm test" failed (exit 1)',
    );
    assert.equal(
      backgroundWorkNotification([{ kind: "monitor", label: "Three ticks", outcome: "updated" }])
        .summary,
      'Monitor "Three ticks" reported new output',
    );
    assert.equal(
      backgroundWorkNotification([
        { kind: "command", label: `${"a".repeat(78)}😀 and more`, outcome: "completed" },
      ]).summary,
      `Command "${"a".repeat(78)}…" finished`,
    );
  });

  it("names every piece of work that ended together, without opening one of them", () => {
    const notification = backgroundWorkNotification([
      { kind: "subagent", label: "Agent B", outcome: "cancelled", childThreadId },
      { kind: "command", label: "Sleep 60 seconds", outcome: "cancelled" },
    ]);
    assert.deepEqual(notification, {
      source: { kind: "background_task" },
      outcome: "cancelled",
      summary: 'Subagent "Agent B" and command "Sleep 60 seconds" were stopped',
    });
    assert.deepInclude(
      backgroundWorkNotification([
        { kind: "command", label: "npm test", outcome: "completed", exitCode: 0 },
        { kind: "command", label: "npm run lint", outcome: "failed", exitCode: 1 },
      ]),
      {
        outcome: "failed",
        summary: 'Command "npm test" finished (exit 0) and command "npm run lint" failed (exit 1)',
      },
    );
  });

  it("counts work it cannot list", () => {
    const reports = ["a", "b", "c", "d"].map((label) => ({
      kind: "subagent" as const,
      label,
      outcome: "completed" as const,
    }));
    assert.deepEqual(backgroundWorkNotification(reports), {
      source: { kind: "subagent" },
      outcome: "completed",
      summary: "4 subagents finished",
    });
    assert.deepEqual(
      backgroundWorkNotification(
        reports.map((report, index) =>
          index === 0 ? { ...report, outcome: "failed" as const } : report,
        ),
      ),
      {
        source: { kind: "subagent" },
        outcome: "failed",
        summary: "1 subagent failed and 3 finished",
      },
    );
  });
});
