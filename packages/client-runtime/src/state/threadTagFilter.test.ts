import { EnvironmentId, ThreadId } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import { threadKey } from "./entities.ts";
import { hiddenThreadKeys, NO_HIDDEN_THREADS, visibleLinkedThreads } from "./threadTagFilter.ts";

const local = EnvironmentId.make("local");
const linked = EnvironmentId.make("linked");

const thread = (id: string, tags: Array<string>) => ({
  id: ThreadId.make(id),
  tags,
  lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: ThreadId.make(id) },
});
const forkOf = (id: string, tags: Array<string>, parent: string) => ({
  id: ThreadId.make(id),
  tags,
  lineage: {
    parentThreadId: ThreadId.make(parent),
    relationshipToParent: "fork" as const,
    rootThreadId: ThreadId.make(parent),
  },
});
const sideChatOf = (id: string, tags: Array<string>, parent: string) => ({
  id: ThreadId.make(id),
  tags,
  lineage: {
    parentThreadId: ThreadId.make(parent),
    relationshipToParent: "fork" as const,
    rootThreadId: ThreadId.make(parent),
    sideChat: true as const,
  },
});

const localThreads = [
  thread("private", ["private"]),
  sideChatOf("private-side-chat", [], "private"),
  forkOf("private-fork", [], "private"),
  thread("plain", []),
  sideChatOf("plain-private-side-chat", ["private"], "plain"),
];
const linkedThreads = [thread("linked-client", ["client"])];
const hiddenIds = (localTags: Array<string> | null, linkedTags: Array<string> | null) =>
  [
    ...hiddenThreadKeys([
      { environmentId: local, threads: localThreads, hiddenTags: localTags },
      { environmentId: linked, threads: linkedThreads, hiddenTags: linkedTags },
    ]),
  ].toSorted();
const key = (environmentId: EnvironmentId, id: string) =>
  threadKey({ environmentId, threadId: ThreadId.make(id) });

describe("hiddenThreadKeys", () => {
  it("hides nothing while every filter is off", () => {
    expect(hiddenIds(null, null)).toEqual([]);
    expect(
      hiddenThreadKeys([{ environmentId: local, threads: localThreads, hiddenTags: null }]),
    ).toBe(NO_HIDDEN_THREADS);
  });

  it("hides a tagged thread with its side chats, but not its forks", () => {
    expect(hiddenIds(["private"], null)).toEqual(
      [key(local, "private"), key(local, "private-side-chat")].toSorted(),
    );
  });

  it("judges an archive page against live hidden parents", () => {
    const archived = hiddenThreadKeys(
      [{ environmentId: local, threads: [localThreads[1]!], hiddenTags: null }],
      new Set([key(local, "private")]),
    );
    expect([...archived]).toEqual([key(local, "private-side-chat")]);
  });

  it("hides a side chat whose parent is not loaded while any environment hides tags", () => {
    const orphan = sideChatOf("orphan-side-chat", [], "archived");
    const keys = (localTags: Array<string> | null, linkedTags: Array<string> | null) => [
      ...hiddenThreadKeys([
        { environmentId: local, threads: [], hiddenTags: localTags },
        { environmentId: linked, threads: [orphan], hiddenTags: linkedTags },
      ]),
    ];
    expect(keys(["private"], null)).toEqual([key(linked, "orphan-side-chat")]);
    expect(keys(null, ["client"])).toEqual([key(linked, "orphan-side-chat")]);
    expect(keys(null, null)).toEqual([]);
  });

  it("applies each environment's own tags", () => {
    expect(hiddenIds(null, ["client", "private"])).toEqual([key(linked, "linked-client")]);
  });

  it("judges loaded PR rows by visibility and leaves out unloaded rows while hiding", () => {
    const hidden = hiddenThreadKeys([
      { environmentId: local, threads: localThreads, hiddenTags: ["private"] },
    ]);
    const rows = [
      { id: ThreadId.make("private-side-chat") },
      { id: ThreadId.make("plain-private-side-chat") },
      { id: ThreadId.make("off-shell") },
    ];
    const loaded = localThreads.map((entry) => ({ environmentId: local, threadId: entry.id }));
    const visible = (hiding: boolean) =>
      visibleLinkedThreads(rows, local, loaded, hidden, hiding).map((row) => row.id);
    expect(visible(true)).toEqual(["plain-private-side-chat"]);
    // Another machine hides tags while nothing here is hidden: unloaded rows still stay out.
    expect(
      visibleLinkedThreads(rows, local, loaded, NO_HIDDEN_THREADS, true).map((row) => row.id),
    ).toEqual(["private-side-chat", "plain-private-side-chat"]);
    expect(visibleLinkedThreads(rows, local, loaded, NO_HIDDEN_THREADS, false)).toBe(rows);
  });

  it("lets a live hidden parent win over the same parent being loaded elsewhere", () => {
    const parentKey = key(local, "private");
    const archived = hiddenThreadKeys(
      [{ environmentId: local, threads: [localThreads[1]!], hiddenTags: null }],
      new Set([parentKey]),
      new Set([parentKey]),
    );
    expect([...archived]).toEqual([key(local, "private-side-chat")]);
  });
});
