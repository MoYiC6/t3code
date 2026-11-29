import { CommandId, ProjectId, type AgentSessionProjectCandidate } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { piHome, resolvePiSessionsDir } from "@t3tools/provider-pi/server/usage";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

import * as Scheduler from "../scheduling/Scheduler.ts";
import * as AgentSessionImporter from "./AgentSessionImporter.ts";
import * as AgentSessionScanner from "./AgentSessionScanner.ts";
import * as ProjectService from "./ProjectService.ts";

// The importer only takes sessions from the last 30 days; older folders would be empty projects.
const RECENT_PROJECT_WINDOW_MS = 30 * 24 * 60 * 60 * 1000;
// Pi appends to its session file during every turn, T3's own turns included.
const MIN_SYNC_INTERVAL_MS = 30_000;

/**
 * Keeps the sidebar in step with Pi's own session list: Pi sessions started anywhere
 * (the terminal included) become T3 threads, under a project for their folder.
 * Projects and threads the user deleted stay deleted.
 */
export const make = Effect.gen(function* () {
  const scanner = yield* AgentSessionScanner.AgentSessionScanner;
  const importer = yield* AgentSessionImporter.AgentSessionImporter;
  const projects = yield* ProjectService.ProjectService;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const environment = yield* HostProcess.Environment;
  const homeDir = yield* HostProcess.HomeDirectory;
  const platform = yield* HostProcess.Platform;
  const sessionsDir = resolvePiSessionsDir(
    environment,
    piHome(environment, homeDir, platform),
    path,
  );

  const listOrEmpty = (directory: string) =>
    fileSystem.readDirectory(directory).pipe(Effect.orElseSucceed((): ReadonlyArray<string> => []));

  // Sizes and mtimes of every session file: cheap enough to read on each scheduler tick.
  const fingerprint = Effect.gen(function* () {
    const parts: Array<string> = [];
    for (const folder of yield* listOrEmpty(sessionsDir)) {
      const folderPath = path.join(sessionsDir, folder);
      for (const file of yield* listOrEmpty(folderPath)) {
        const info = yield* fileSystem
          .stat(path.join(folderPath, file))
          .pipe(Effect.option, Effect.map(Option.getOrUndefined));
        if (info === undefined) continue;
        parts.push(
          `${folder}/${file}:${info.size}:${Option.getOrUndefined(info.mtime)?.getTime() ?? 0}`,
        );
      }
    }
    return parts.sort().join("\n");
  });

  const projectIdFor = Effect.fn("PiSessionSync.projectIdFor")(function* (
    candidate: AgentSessionProjectCandidate,
  ) {
    if (candidate.projectId !== undefined) return candidate.projectId;
    const deleted = yield* projects.getByWorkspaceRoot(candidate.path, { includeDeleted: true });
    if (Option.isSome(deleted)) return null;
    const id = yield* random.uuidV4();
    const { project } = yield* projects
      .bootstrap({
        commandId: CommandId.make(`pi-session-sync:${id}`),
        projectId: ProjectId.make(id),
        title: candidate.title,
        workspaceRoot: candidate.path,
      })
      .pipe(
        // bootstrap reads before locking; racing creates return the winner in a conflict.
        Effect.catchTags({
          ProjectConflictError: (conflict) =>
            Effect.succeed({ project: { id: conflict.conflictingProjectId } }),
        }),
      );
    return project.id;
  });

  const sync = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    const { candidates } = yield* scanner.scan;
    for (const candidate of candidates) {
      if (candidate.lastActiveAt === null) continue;
      if (Date.parse(candidate.lastActiveAt) < now - RECENT_PROJECT_WINDOW_MS) continue;
      yield* Effect.gen(function* () {
        const projectId = yield* projectIdFor(candidate);
        if (projectId === null) return;
        yield* importer.importRecentAgentThreads(
          { projectId, expectedWorkspaceRoot: candidate.path },
          { restoreDeleted: false, settle: false },
        );
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("Could not sync Pi sessions", { path: candidate.path, cause }),
        ),
      );
    }
  });

  let lastFingerprint: string | null = null;
  let lastSyncAt = Number.NEGATIVE_INFINITY;
  const runDueWork = Effect.gen(function* () {
    const now = yield* Clock.currentTimeMillis;
    if (now - lastSyncAt < MIN_SYNC_INTERVAL_MS) return;
    const current = yield* fingerprint;
    if (current === lastFingerprint) return;
    lastSyncAt = now;
    yield* sync;
    lastFingerprint = current;
  });

  return runDueWork;
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const runDueWork = yield* make;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("pi-session-sync", runDueWork);
  }),
);
