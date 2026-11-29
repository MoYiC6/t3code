import type { AcpRegistryDriverEnv } from "@t3tools/provider-acp-registry/server";
import type { AntigravityDriver, AntigravityDriverEnv } from "./Drivers/AntigravityDriver.ts";
import type { ClaudeDriver, ClaudeDriverEnv } from "./Drivers/ClaudeDriver.ts";
import type { CodexDriver, CodexDriverEnv } from "./Drivers/CodexDriver.ts";
import type { CursorDriver, CursorDriverEnv } from "@t3tools/provider-cursor/server";
import type { FxDriverEnv } from "@t3tools/provider-fx/server";
import type { GrokDriver, GrokDriverEnv } from "@t3tools/provider-grok/server";
import type { OpenCodeDriver, OpenCodeDriverEnv } from "@t3tools/provider-opencode/server";
import type { MuseDriver, MuseDriverEnv } from "@t3tools/provider-muse/server";
import { PiDriver, type PiDriverEnv } from "@t3tools/provider-pi/server";
import type {
  AnyProviderDriver,
  ProviderUsageReaderEnv,
} from "@t3tools/provider-core/server/driver";
import type { KiroDriverEnv } from "@t3tools/provider-kiro/server";

export type BuiltInDriversEnv =
  | AcpRegistryDriverEnv
  | AntigravityDriverEnv
  | ClaudeDriverEnv
  | CodexDriverEnv
  | CursorDriverEnv
  | FxDriverEnv
  | GrokDriverEnv
  | KiroDriverEnv
  | OpenCodeDriverEnv
  | PiDriverEnv
  | MuseDriverEnv;

// This build drives Pi only; the other provider packages are removed in a later phase (#1).
export const BUILT_IN_DRIVERS: ReadonlyArray<AnyProviderDriver<BuiltInDriversEnv>> = [PiDriver];

export type BuiltInUsageReadersEnv =
  | ProviderUsageReaderEnv<typeof ClaudeDriver>
  | ProviderUsageReaderEnv<typeof CodexDriver>
  | ProviderUsageReaderEnv<typeof GrokDriver>
  | ProviderUsageReaderEnv<typeof OpenCodeDriver>
  | ProviderUsageReaderEnv<typeof AntigravityDriver>
  | ProviderUsageReaderEnv<typeof CursorDriver>
  | ProviderUsageReaderEnv<typeof PiDriver>
  | ProviderUsageReaderEnv<typeof MuseDriver>;

export const BUILT_IN_USAGE_DRIVERS: ReadonlyArray<
  AnyProviderDriver<BuiltInDriversEnv, BuiltInUsageReadersEnv>
> = [PiDriver];
