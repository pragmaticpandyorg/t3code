import type { RelayEnvironmentStatusResponse } from "@t3tools/contracts/relay";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as Option from "effect/Option";
import * as Scope from "effect/Scope";
import * as SubscriptionRef from "effect/SubscriptionRef";
import { RelayConnectionRegistration } from "./catalog.ts";
import { orchestrationProtocolCompatibilityError } from "./compatibility.ts";
import { RelayConnectionTarget } from "./model.ts";
import { RelayAutoAdd, relayEnvironmentsToAutoAdd } from "./relayAutoAdd.ts";

import * as ConnectionResolver from "./resolver.ts";
import * as ConnectionDriver from "./driver.ts";
import * as EnvironmentRegistry from "./registry.ts";
import * as ConnectionOnboarding from "./onboarding.ts";
import { connectionRoutes, hasRelayRoute } from "./routes.ts";
import * as PlatformConnectionSource from "../platform/source.ts";
import * as RelayEnvironmentDiscovery from "../relay/discovery.ts";
import * as RemoteEnvironmentAuthorization from "../authorization/service.ts";
import * as RpcSession from "../rpc/session.ts";

export const watchDiscoveredCompatibility = Effect.fn("connection.watchDiscoveredCompatibility")(
  function* () {
    const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
    const discovery = yield* RelayEnvironmentDiscovery.RelayEnvironmentDiscovery;
    const seenChecks = new Map<string, RelayEnvironmentStatusResponse>();
    yield* Stream.merge(
      SubscriptionRef.changes(discovery.state),
      SubscriptionRef.changes(registry.entries),
    ).pipe(
      Stream.runForEach(() =>
        Effect.gen(function* () {
          const current = yield* SubscriptionRef.get(discovery.state);
          if (!current.refreshing) {
            for (const environmentId of seenChecks.keys()) {
              if (!current.environments.has(environmentId)) seenChecks.delete(environmentId);
            }
          }
          const registered = yield* SubscriptionRef.get(registry.entries);
          for (const entry of current.environments.values()) {
            const status = Option.getOrNull(entry.status);
            const descriptor = status?.descriptor;
            if (status === null || descriptor === undefined) continue;
            const environmentId = entry.environment.environmentId;
            // Discovery describes the server behind the relay route. A direct
            // connection (the desktop's own server, a saved URL, SSH) can reach
            // a different server with the same environment id, such as a
            // preview app that shares the home directory.
            const saved = registered.get(environmentId);
            if (
              saved === undefined ||
              connectionRoutes(saved).length !== 1 ||
              !hasRelayRoute(saved)
            )
              continue;
            const previous = seenChecks.get(environmentId);
            const fresh =
              previous?.checkedAt !== status.checkedAt ||
              (previous.descriptor?.orchestrationProtocolVersion ?? 1) !==
                (descriptor.orchestrationProtocolVersion ?? 1) ||
              previous.descriptor?.serverVersion !== descriptor.serverVersion;
            const error = orchestrationProtocolCompatibilityError(descriptor);
            // A replayed health result must not clear a newer socket rejection.
            if (error !== null || fresh) yield* registry.setCompatibility(environmentId, error);
            seenChecks.set(environmentId, status);
          }
        }).pipe(
          Effect.catch((error) =>
            Effect.logWarning("Could not apply discovered environment compatibility.", { error }),
          ),
        ),
      ),
    );
  },
);

export const watchRelayAutoAdd = Effect.fn("connection.watchRelayAutoAdd")(function* () {
  const scope = yield* Scope.Scope;
  const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
  const discovery = yield* RelayEnvironmentDiscovery.RelayEnvironmentDiscovery;
  const autoAdd = yield* RelayAutoAdd;
  // A failed add is released for the next app start but not retried before, so it cannot loop.
  // An add cut short by the app closing stays claimed; a manual Add recovers it.
  const attempted = new Set<string>();
  let listingRequested = false;
  let baselineRelistedFor: string | null = null;
  let baselineRelisting = false;
  const recordBaseline = Effect.gen(function* () {
    const state = yield* SubscriptionRef.get(discovery.state);
    // Only a listing that just succeeded counts; an older one would miss machines that joined since.
    if (
      !state.listed ||
      state.refreshing ||
      state.offline ||
      Option.isSome(state.error) ||
      state.accountId === null
    )
      return;
    yield* autoAdd.completeBaseline(
      state.accountId,
      [...state.environments.values()].map(({ environment }) => environment.environmentId),
    );
  });
  yield* Stream.mergeAll(
    [
      Stream.map(autoAdd.changes, () => undefined),
      Stream.map(SubscriptionRef.changes(discovery.state), () => undefined),
      Stream.map(SubscriptionRef.changes(registry.entries), () => undefined),
    ],
    { concurrency: "unbounded" },
  ).pipe(
    Stream.runForEach(() =>
      Effect.gen(function* () {
        const preferences = yield* autoAdd.get;
        if (!preferences.enabled) {
          listingRequested = false;
          baselineRelistedFor = null;
          return;
        }
        const state = yield* SubscriptionRef.get(discovery.state);
        // Nothing may have listed the account yet, and discovery only relists on wakeups after that.
        if (!state.listed && !state.refreshing && !listingRequested) {
          listingRequested = true;
          yield* discovery.refresh.pipe(Effect.forkIn(scope));
          return;
        }
        if (!state.listed || state.accountId === null || baselineRelisting) return;
        // Machines already on the account, when auto-add is turned on or another account signs
        // in, are recorded rather than added. Relist first so the record is current.
        if (preferences.baselineAccountId !== state.accountId) {
          if (baselineRelistedFor === state.accountId) return yield* recordBaseline;
          baselineRelistedFor = state.accountId;
          baselineRelisting = true;
          yield* discovery.refresh.pipe(
            Effect.ensuring(Effect.sync(() => (baselineRelisting = false))),
            Effect.andThen(recordBaseline),
            Effect.catch((error) =>
              Effect.logWarning("Could not record the T3 Connect machines already added.", {
                error,
              }),
            ),
            Effect.forkIn(scope),
          );
          return;
        }
        const saved = yield* SubscriptionRef.get(registry.entries);
        const additions = relayEnvironmentsToAutoAdd({
          discovery: state,
          savedEnvironmentIds: new Set(saved.keys()),
          ignoredEnvironmentIds: preferences.ignoredEnvironmentIds,
          attemptedEnvironmentIds: attempted,
        });
        for (const environment of additions) {
          attempted.add(environment.environmentId);
          if (!(yield* autoAdd.claim(environment.environmentId))) continue;
          const registered = yield* registry
            .register(
              new RelayConnectionRegistration({
                target: new RelayConnectionTarget({
                  environmentId: environment.environmentId,
                  label: environment.label,
                }),
              }),
            )
            .pipe(
              Effect.catch((error) =>
                Effect.logWarning("Could not add a T3 Connect machine automatically.", {
                  environmentId: environment.environmentId,
                  error,
                }).pipe(Effect.as(false)),
              ),
            );
          if (registered) {
            yield* autoAdd.reportAdded(environment);
          } else {
            yield* autoAdd.setIgnored(environment.environmentId, false);
          }
        }
      }).pipe(
        Effect.catch((error) =>
          Effect.logWarning("Could not add T3 Connect machines automatically.", { error }),
        ),
      ),
    ),
  );
});

export function layerWithOptions(options: RpcSession.RpcSessionOptions) {
  const layerDriver = ConnectionDriver.layer.pipe(
    Layer.provide(Layer.mergeAll(ConnectionResolver.layer, RpcSession.layer(options))),
  );
  const layerRegistry = EnvironmentRegistry.layer.pipe(Layer.provide(layerDriver));
  const layerOnboarding = ConnectionOnboarding.layer.pipe(Layer.provide(layerRegistry));
  const layerConnectionServices = Layer.mergeAll(
    layerRegistry,
    RelayEnvironmentDiscovery.layer,
    layerOnboarding,
    ConnectionResolver.layer,
  );
  const layerConnectionStartup = Layer.effectDiscard(
    Effect.gen(function* () {
      const registry = yield* EnvironmentRegistry.EnvironmentRegistry;
      const platformSource = yield* PlatformConnectionSource.PlatformConnectionSource;
      yield* watchDiscoveredCompatibility().pipe(Effect.forkScoped);
      yield* watchRelayAutoAdd().pipe(Effect.forkScoped);
      yield* registry.start;
      yield* platformSource.registrations.pipe(
        Stream.runForEach(registry.reconcilePlatform),
        Effect.forkScoped,
      );
    }).pipe(Effect.withSpan("clientRuntime.connection.application.start")),
  );
  return layerConnectionStartup.pipe(
    Layer.provideMerge(layerConnectionServices),
    Layer.provideMerge(RemoteEnvironmentAuthorization.layer),
  );
}

export const layer = layerWithOptions({});
