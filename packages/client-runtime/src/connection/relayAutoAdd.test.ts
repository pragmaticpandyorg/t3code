import { EnvironmentId, ORCHESTRATION_PROTOCOL_VERSION } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Option from "effect/Option";

import {
  EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
  type RelayDiscoveredEnvironment,
  type RelayEnvironmentAvailability,
} from "../relay/discovery.ts";
import { relayEnvironmentsToAutoAdd } from "./relayAutoAdd.ts";

const ID = EnvironmentId.make("environment-new");

function machine(
  availability: RelayEnvironmentAvailability,
  orchestrationProtocolVersion: number | null = ORCHESTRATION_PROTOCOL_VERSION,
): RelayDiscoveredEnvironment {
  const endpoint = {
    httpBaseUrl: "https://relay.example.test",
    wsBaseUrl: "wss://relay.example.test",
    providerKind: "manual" as const,
  };
  return {
    environment: {
      environmentId: ID,
      label: "New machine",
      endpoint,
      linkedAt: "2026-11-01T00:00:00Z",
    },
    availability,
    status:
      orchestrationProtocolVersion === null
        ? Option.none()
        : Option.some({
            environmentId: ID,
            endpoint,
            status: availability === "offline" ? "offline" : "online",
            checkedAt: "2026-11-01T00:00:00Z",
            descriptor: {
              environmentId: ID,
              label: "New machine",
              platform: { os: "linux", arch: "x64" },
              serverVersion: "2.0.0",
              orchestrationProtocolVersion,
              capabilities: { repositoryIdentity: true },
            },
          }),
    error: Option.none(),
  };
}

describe("relayEnvironmentsToAutoAdd", () => {
  it.each([
    { name: "a new online machine", entry: machine("online"), adds: true },
    { name: "an offline machine", entry: machine("offline"), adds: true },
    { name: "a machine whose health check failed", entry: machine("error", null), adds: true },
    { name: "a machine still being checked", entry: machine("checking", null), adds: false },
    {
      name: "a machine this client cannot talk to",
      entry: machine("online", ORCHESTRATION_PROTOCOL_VERSION + 1),
      adds: false,
    },
    { name: "a saved machine", entry: machine("online"), saved: true, adds: false },
    { name: "a removed machine", entry: machine("online"), dismissed: true, adds: false },
    { name: "a machine already tried", entry: machine("online"), attempted: true, adds: false },
    { name: "an unfinished account list", entry: machine("online"), listed: false, adds: false },
    {
      name: "a machine linked before auto-add was turned on",
      entry: machine("online"),
      enabledSince: "2026-11-02T00:00:00Z",
      adds: false,
    },
  ])("$name", ({ entry, saved, dismissed, attempted, listed, enabledSince, adds }) => {
    const additions = relayEnvironmentsToAutoAdd({
      discovery: {
        ...EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
        listed: listed ?? true,
        environments: new Map([[ID, entry]]),
      },
      enabledSinceEpochMs: Date.parse(enabledSince ?? "2026-10-01T00:00:00Z"),
      savedEnvironmentIds: new Set(saved ? [ID] : []),
      dismissedEnvironmentIds: dismissed ? [ID] : [],
      attemptedEnvironmentIds: new Set(attempted ? [ID] : []),
    });
    expect(additions.map((environment) => environment.environmentId)).toEqual(adds ? [ID] : []);
  });
});
