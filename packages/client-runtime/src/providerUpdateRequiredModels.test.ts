import { ProviderDriverKind } from "@t3tools/contracts";
import { describe, expect, it } from "vite-plus/test";

import {
  formatProviderUpdateRequiredNotice,
  providerUpdateChannelLags,
} from "./providerUpdateRequiredModels.ts";

describe("formatProviderUpdateRequiredNotice", () => {
  it("does not ask for an update the install's own channel cannot deliver", () => {
    const lagging = {
      driver: ProviderDriverKind.make("pi"),
      updateRequiredModels: [{ slug: "pi-model-2", name: "Pi Model 2", minVersion: "2.1.321" }],
      versionAdvisory: {
        status: "current" as const,
        currentVersion: "2.1.311",
        latestVersion: "2.1.311",
        updateCommand: "brew upgrade --cask pi",
        canUpdate: true,
        checkedAt: null,
        message: null,
      },
    };

    expect(providerUpdateChannelLags(lagging)).toBe(true);
    expect(
      formatProviderUpdateRequiredNotice({
        ...lagging,
        versionAdvisory: { ...lagging.versionAdvisory, latestVersion: "2.1.330" },
      }),
    ).toBe("Update Pi to v2.1.321 or newer to use Pi Model 2.");
    expect(
      providerUpdateChannelLags({
        ...lagging,
        versionAdvisory: { ...lagging.versionAdvisory, latestVersion: "2.1.330" },
      }),
    ).toBe(false);
  });
});
