import * as Effect from "effect/Effect";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { AsyncResult, Atom } from "effect/reactivity";

import { DEFAULT_RELAY_AUTO_ADD_PREFERENCES, RelayAutoAdd } from "../connection/relayAutoAdd.ts";
import * as RelayEnvironmentDiscovery from "../relay/discovery.ts";
import type { RelayClientEnvironmentRecord } from "@t3tools/contracts/relay";
import { createRuntimeCommand } from "./runtime.ts";

export function createRelayEnvironmentDiscoveryAtoms<R, E>(
  runtime: Atom.AtomRuntime<RelayEnvironmentDiscovery.RelayEnvironmentDiscovery | R, E>,
) {
  const stateAtom = runtime.atom(
    Stream.unwrap(
      RelayEnvironmentDiscovery.RelayEnvironmentDiscovery.pipe(
        Effect.map((discovery) => SubscriptionRef.changes(discovery.state)),
      ),
    ),
    { initialValue: RelayEnvironmentDiscovery.EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE },
  );
  const stateValueAtom = Atom.make((get) =>
    AsyncResult.getOrElse(
      get(stateAtom),
      () => RelayEnvironmentDiscovery.EMPTY_RELAY_ENVIRONMENT_DISCOVERY_STATE,
    ),
  ).pipe(Atom.withLabel("relay-environment-discovery-value"));
  const refresh = createRuntimeCommand(runtime, {
    label: "relay-environment-discovery:refresh",
    concurrency: { mode: "singleFlight", key: () => "refresh" },
    execute: (_input: void) =>
      RelayEnvironmentDiscovery.RelayEnvironmentDiscovery.pipe(
        Effect.flatMap((discovery) => discovery.refresh),
      ),
  });

  const refreshAfterMutation = createRuntimeCommand(runtime, {
    label: "relay-environment-discovery:refresh-after-mutation",
    concurrency: { mode: "serial", key: () => "refresh-after-mutation" },
    execute: (_input: void) =>
      RelayEnvironmentDiscovery.RelayEnvironmentDiscovery.pipe(
        Effect.flatMap((discovery) => discovery.refresh),
      ),
  });

  const autoAddAtom = runtime.atom(
    Stream.unwrap(RelayAutoAdd.pipe(Effect.map((autoAdd) => autoAdd.changes))),
    {
      initialValue: DEFAULT_RELAY_AUTO_ADD_PREFERENCES,
    },
  );
  const autoAddEnabledAtom = Atom.make(
    (get) =>
      AsyncResult.getOrElse(get(autoAddAtom), () => DEFAULT_RELAY_AUTO_ADD_PREFERENCES).enabled,
  ).pipe(Atom.withLabel("relay-environment-auto-add-enabled"));
  const setAutoAddEnabled = createRuntimeCommand(runtime, {
    label: "relay-environment-auto-add:set-enabled",
    concurrency: { mode: "serial", key: () => "set-enabled" },
    execute: (enabled: boolean) =>
      RelayAutoAdd.pipe(Effect.flatMap((autoAdd) => autoAdd.setEnabled(enabled))),
  });

  const checkForNewMachines = createRuntimeCommand(runtime, {
    label: "relay-environment-auto-add:check",
    concurrency: { mode: "singleFlight", key: () => "check" },
    execute: Effect.fn("RelayAutoAdd.checkForNewMachines")(function* (_input: void) {
      const autoAdd = yield* RelayAutoAdd;
      if (!(yield* autoAdd.get).enabled) return;
      const discovery = yield* RelayEnvironmentDiscovery.RelayEnvironmentDiscovery;
      yield* discovery.checkRegistrations;
    }),
  });

  // The latest machine this client added on its own, for a notice with a way to undo it.
  const autoAddedAtom = runtime.atom(
    Stream.unwrap(
      RelayAutoAdd.pipe(
        Effect.map((autoAdd) =>
          Stream.map(
            autoAdd.added,
            (environment): RelayClientEnvironmentRecord | null => environment,
          ),
        ),
      ),
    ),
    { initialValue: null },
  );

  return {
    stateAtom,
    autoAddedAtom,
    checkForNewMachines,
    autoAddEnabledAtom,
    setAutoAddEnabled,
    stateValueAtom,
    refresh,
    refreshAfterMutation,
  };
}
