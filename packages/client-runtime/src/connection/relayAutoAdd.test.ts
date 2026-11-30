import { EnvironmentId, ORCHESTRATION_PROTOCOL_VERSION } from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";

import {
  EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
  type RelayDiscoveredEnvironment,
  type RelayEnvironmentAvailability,
} from "../relay/discovery.ts";
import {
  type RelayAutoAddFlags,
  makeRelayAutoAdd,
  relayEnvironmentsToAutoAdd,
} from "./relayAutoAdd.ts";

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
    {
      name: "a machine already there, or removed",
      entry: machine("online"),
      ignored: true,
      adds: false,
    },
    { name: "a machine already tried", entry: machine("online"), attempted: true, adds: false },
    { name: "an unfinished account list", entry: machine("online"), listed: false, adds: false },
  ])("$name", ({ entry, saved, ignored, attempted, listed, adds }) => {
    const additions = relayEnvironmentsToAutoAdd({
      discovery: {
        ...EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
        listed: listed ?? true,
        environments: new Map([[ID, entry]]),
      },
      savedEnvironmentIds: new Set(saved ? [ID] : []),
      ignoredEnvironmentIds: ignored ? [ID] : [],
      attemptedEnvironmentIds: new Set(attempted ? [ID] : []),
    });
    expect(additions.map((environment) => environment.environmentId)).toEqual(adds ? [ID] : []);
  });
});

describe("makeRelayAutoAdd", () => {
  it.effect("keeps every tab on the latest setting and never restores an old one", () =>
    Effect.gen(function* () {
      // Two tabs share one storage; a change signals the other tab, as storage events do.
      const flags = yield* Ref.make<RelayAutoAddFlags>({ enabled: false, baselineAccountId: null });
      const ignored = yield* Ref.make<ReadonlyArray<EnvironmentId>>([]);
      const signals = yield* PubSub.unbounded<void>();
      const tab = () =>
        makeRelayAutoAdd({
          read: Effect.all({ flags: Ref.get(flags), ids: Ref.get(ignored) }).pipe(
            Effect.map(({ flags, ids }) => ({ ...flags, ignoredEnvironmentIds: ids })),
          ),
          setFlags: (next) =>
            Ref.set(flags, next).pipe(Effect.andThen(PubSub.publish(signals, undefined))),
          setIgnored: (ids, value) =>
            Ref.update(ignored, (current) => [
              ...current.filter((id) => !ids.includes(id)),
              ...(value ? ids : []),
            ]).pipe(Effect.andThen(PubSub.publish(signals, undefined))),
          externalChanges: Stream.fromPubSub(signals),
        });
      const first = yield* tab();
      const stale = yield* tab();

      yield* first.setEnabled(true);
      expect(yield* Ref.get(flags)).toEqual({ enabled: true, baselineAccountId: null });
      yield* first.completeBaseline("account", [ID]);
      // Only one tab claims a new machine, so it is added and announced once.
      const joined = EnvironmentId.make("environment-joined");
      expect([yield* first.claim(joined), yield* stale.claim(joined)]).toEqual([true, false]);
      yield* first.setEnabled(false);
      yield* stale.changes.pipe(
        Stream.filter((preferences) => !preferences.enabled),
        Stream.runHead,
      );

      // A write from the tab that saw the setting on keeps it off and keeps the other entries.
      const other = EnvironmentId.make("environment-other");
      yield* stale.setIgnored(other, true);
      expect(yield* Ref.get(flags)).toEqual({ enabled: false, baselineAccountId: null });
      expect(yield* Ref.get(ignored)).toEqual([ID, joined, other]);
    }).pipe(Effect.scoped),
  );
});
