// @effect-diagnostics nodeBuiltinImport:off -- the SDK's synchronous spawn callback must record ownership before releasing the child.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import * as ServerConfig from "../config.ts";
import * as ProcessLauncher from "./ProcessLauncher.ts";

const ProcessIdentity = Schema.Struct({
  pid: Schema.Int.check(Schema.isBetween({ minimum: 2, maximum: Number.MAX_SAFE_INTEGER })),
  startTime: Schema.String,
});
const OwnershipRecord = Schema.Struct({
  version: Schema.Literal(1),
  instanceId: Schema.String,
  hostname: Schema.String,
  stateDir: Schema.String,
  owner: ProcessIdentity,
  processes: Schema.Array(Schema.Struct({ ...ProcessIdentity.fields, pgid: Schema.Int })),
});
const decodeRecord = Schema.decodeUnknownSync(Schema.fromJsonString(OwnershipRecord));

/** A Linux process from `/proc/<pid>/stat`; zombies keep their pid and starttime until reaped. */
export function readLinuxProcess(pid: number):
  | {
      readonly pid: number;
      readonly ppid: number;
      readonly pgid: number;
      readonly startTime: string;
      readonly zombie: boolean;
    }
  | undefined {
  try {
    const stat = NodeFS.readFileSync(`/proc/${pid}/stat`, "utf8");
    const commandEnd = stat.lastIndexOf(")");
    if (commandEnd < 0) return undefined;
    // After comm: state, ppid, pgrp, … starttime (field 22, index 19).
    const fields = stat
      .slice(commandEnd + 2)
      .trim()
      .split(/\s+/);
    const ppid = Number(fields[1]);
    const pgid = Number(fields[2]);
    const startTime = fields[19];
    if (!Number.isSafeInteger(ppid) || !Number.isSafeInteger(pgid) || startTime === undefined) {
      return undefined;
    }
    return { pid, ppid, pgid, startTime, zombie: fields[0] === "Z" };
  } catch {
    return undefined;
  }
}

// A concurrent exit can remove the record. Incomplete/unknown records never authorize a signal.
const readRecord = (recordPath: string) => {
  try {
    return decodeRecord(NodeFS.readFileSync(recordPath, "utf8"));
  } catch {
    return undefined;
  }
};

export const ProviderProcesses = Context.Reference<{
  readonly register?: (pid: number) => () => void;
  readonly hasOtherLiveOwner: boolean;
}>("t3/process/ProviderProcesses", { defaultValue: () => ({ hasOtherLiveOwner: false }) });

const make = Effect.gen(function* () {
  const platform = yield* HostProcess.Platform;
  if (platform !== "linux") return { hasOtherLiveOwner: false };
  const { stateDir } = yield* ServerConfig.ServerConfig;
  const processLauncher = yield* ProcessLauncher.ProcessLauncher;
  const runSync = Effect.runSyncWith(yield* Effect.context<never>());
  const directory = NodePath.join(stateDir, "provider-processes");
  const hostname = NodeOS.hostname();
  const boot = NodeFS.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
  const identity = (pid: number) => {
    const observed = readLinuxProcess(pid);
    if (observed === undefined || observed.zombie) return undefined;
    return { ...observed, startTime: `${boot}:${observed.startTime}` };
  };
  const matches = (expected: typeof ProcessIdentity.Type) =>
    identity(expected.pid)?.startTime === expected.startTime;
  const kill = (survivor: typeof ProcessIdentity.Type) => {
    try {
      process.kill(survivor.pid, "SIGKILL");
    } catch {}
  };
  const owner = identity(process.pid);
  if (owner === undefined) return yield* Effect.die(new Error("Cannot identify provider owner"));
  NodeFS.mkdirSync(directory, { recursive: true });

  const writeRecord = (processes: (typeof OwnershipRecord.Type)["processes"]) => {
    const instanceId = NodeCrypto.randomUUID();
    const recordPath = NodePath.join(directory, `${instanceId}.json`);
    const pendingPath = `${recordPath}.pending`;
    NodeFS.writeFileSync(
      pendingPath,
      JSON.stringify({
        version: 1,
        instanceId,
        hostname,
        stateDir,
        owner: { pid: owner.pid, startTime: owner.startTime },
        processes,
      } satisfies typeof OwnershipRecord.Type),
    );
    NodeFS.renameSync(pendingPath, recordPath);
    return () => NodeFS.rmSync(recordPath, { force: true });
  };
  // Publish the server identity even before its first provider. Another server
  // using this home must not stop the shared systemd slice while we are alive.
  const forgetOwner = writeRecord([]);
  yield* Effect.addFinalizer(() => Effect.sync(forgetOwner));
  let hasOtherLiveOwner = false;

  // Only immutable per-launch records are shared between server instances. A
  // live owner's records belong to that server, even when it uses this home.
  for (const file of NodeFS.readdirSync(directory)) {
    if (!file.endsWith(".json")) continue;
    const recordPath = NodePath.join(directory, file);
    const record = readRecord(recordPath);
    if (record === undefined) continue;
    if (record.hostname !== hostname || record.stateDir !== stateDir) continue;
    if (matches(record.owner)) {
      if (record.owner.pid !== process.pid) hasOtherLiveOwner = true;
      continue;
    }
    let survived = false;
    for (const survivor of record.processes) {
      if (survivor.pid === process.pid || !matches(survivor)) continue;
      // Never infer ownership from argv, executable names, or group membership.
      // Starttime blocks pid reuse between observations.
      // Node has no pidfd_send_signal, so the final read-to-signal race remains.
      kill(survivor);
      for (let attempt = 0; matches(survivor) && !survived; attempt++) {
        survived = attempt === 100;
        if (!survived) yield* Effect.sleep("10 millis");
      }
    }
    // Like a failed slice stop, an unkillable CLI must not keep the server down;
    // its record stays so the next start retries.
    if (survived) {
      yield* Effect.logWarning("Could not stop a provider left by a previous server", { file });
      continue;
    }
    NodeFS.rmSync(recordPath, { force: true });
  }

  // The launcher's own parent is checked so a reused PID of a dead launcher is not trusted.
  const isOwnedParent = (ppid: number) =>
    ppid === process.pid ||
    (ppid === runSync(processLauncher.currentPid) && identity(ppid)?.ppid === process.pid);

  return {
    hasOtherLiveOwner,
    register: (pid: number) => {
      const provider = identity(pid);
      if (provider === undefined || !isOwnedParent(provider.ppid)) {
        throw new Error("Cannot identify spawned provider");
      }
      // A rename keeps startup from seeing a partial write. The child is gated
      // until this returns, so an abrupt death cannot leave an unrecorded CLI.
      return writeRecord([{ pid, startTime: provider.startTime, pgid: provider.pgid }]);
    },
  };
});

export const layer = Layer.effect(ProviderProcesses, make);
