import type { AcpRegistryDriverEnv } from "@t3tools/provider-acp-registry/server";
import type { AntigravityDriver, AntigravityDriverEnv } from "./Drivers/AntigravityDriver.ts";
import type { ClaudeDriver, ClaudeDriverEnv } from "./Drivers/ClaudeDriver.ts";
import type { CodexDriver, CodexDriverEnv } from "./Drivers/CodexDriver.ts";
import { PiDriver, type PiDriverEnv } from "@t3tools/provider-pi/server";
import type {
  AnyProviderDriver,
  ProviderUsageReaderEnv,
} from "@t3tools/provider-core/server/driver";

export type BuiltInDriversEnv =
  | AcpRegistryDriverEnv
  | AntigravityDriverEnv
  | ClaudeDriverEnv
  | CodexDriverEnv
  | PiDriverEnv;

// This build drives Pi only; the other provider packages are removed in a later phase (#1).
export const BUILT_IN_DRIVERS: ReadonlyArray<AnyProviderDriver<BuiltInDriversEnv>> = [PiDriver];

export type BuiltInUsageReadersEnv =
  | ProviderUsageReaderEnv<typeof ClaudeDriver>
  | ProviderUsageReaderEnv<typeof CodexDriver>
  | ProviderUsageReaderEnv<typeof AntigravityDriver>
  | ProviderUsageReaderEnv<typeof PiDriver>;

export const BUILT_IN_USAGE_DRIVERS: ReadonlyArray<
  AnyProviderDriver<BuiltInDriversEnv, BuiltInUsageReadersEnv>
> = [PiDriver];
