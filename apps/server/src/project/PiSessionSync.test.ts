import * as NodeServices from "@effect/platform-node/NodeServices";
import { ProjectId, type AgentSessionProjectCandidate } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { expect, it } from "@effect/vitest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as TestClock from "effect/testing/TestClock";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as PiSessionSync from "./PiSessionSync.ts";
import * as ProjectService from "./ProjectService.ts";

const NOW = Date.parse("2026-11-30T00:00:00.000Z");
const RECENT = "2026-11-29T00:00:00.000Z";

const candidate = (
  path: string,
  lastActiveAt: string | null,
  projectId?: ProjectId,
): AgentSessionProjectCandidate => ({
  path,
  title: path.split("/").at(-1) ?? path,
  ...(projectId === undefined ? {} : { projectId }),
  sources: ["pi"],
  threadCount: 1,
  lastActiveAt,
  alreadyImported: false,
});

it.effect("syncs recent Pi folders into projects, skipping deleted and stale ones", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(NOW);
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const sessionsDir = yield* fs.makeTempDirectoryScoped();
    yield* fs.makeDirectory(path.join(sessionsDir, "--work-app--"));
    const session = path.join(sessionsDir, "--work-app--", "s.jsonl");
    yield* fs.writeFileString(session, "{}\n");

    const imports: Array<{ projectId: ProjectId; restoreDeleted: boolean | undefined }> = [];
    const created: Array<string> = [];
    let scans = 0;
    let due: Effect.Effect<void, unknown> = Effect.void;
    yield* Layer.build(
      PiSessionSync.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            Layer.mock(Scheduler.Scheduler)({
              register: (_name, runDueWork) =>
                Effect.sync(() => {
                  due = runDueWork as Effect.Effect<void, unknown>;
                }),
            }),
            Layer.mock(AgentSessionScanner.AgentSessionScanner)({
              scan: Effect.sync(() => {
                scans += 1;
                return {
                  candidates: [
                    candidate("/work/known", RECENT, ProjectId.make("known")),
                    candidate("/work/new", RECENT),
                    candidate("/work/removed", RECENT),
                    candidate("/work/stale", "2026-01-01T00:00:00.000Z"),
                  ],
                  scannedAt: RECENT,
                };
              }),
            }),
            Layer.mock(AgentSessionImporter.AgentSessionImporter)({
              importRecentAgentThreads: (input, options) =>
                Effect.sync(() => {
                  imports.push({
                    projectId: input.projectId,
                    restoreDeleted: options?.restoreDeleted,
                  });
                  return { importedCount: 0, skippedCount: 0 };
                }),
            }),
            Layer.mock(ProjectService.ProjectService)({
              getByWorkspaceRoot: (root) =>
                Effect.succeed(root === "/work/removed" ? Option.some({} as never) : Option.none()),
              bootstrap: (input) =>
                Effect.sync(() => {
                  created.push(input.workspaceRoot);
                  return { project: { id: input.projectId } as never, created: true };
                }),
            }),
          ),
        ),
      ),
    ).pipe(
      Effect.provideService(HostProcess.Environment, {
        PI_CODING_AGENT_SESSION_DIR: sessionsDir,
      }),
    );

    yield* due;
    expect(created).toEqual(["/work/new"]);
    expect(imports.map((entry) => entry.restoreDeleted)).toEqual([false, false]);
    expect(imports[0]?.projectId).toBe("known");

    // Unchanged files do not scan again, even once the interval has passed.
    yield* TestClock.adjust("1 minute");
    yield* due;
    expect(scans).toBe(1);

    yield* fs.writeFileString(session, "{}\n{}\n");
    yield* due;
    expect(scans).toBe(2);
  }).pipe(
    Effect.scoped,
    Effect.provide(Layer.merge(NodeServices.layer, SecureRandom.layerWebCrypto)),
  ),
);
