import { msg } from "gt-i18n";
import { translatableDetail } from "../errors/translatable.ts";
import { EnvironmentId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import type { RelayEnvironmentDiscoveryState } from "../relay/discovery.ts";
import { orchestrationProtocolCompatibilityError } from "./compatibility.ts";
import { ConnectionBlockedError, type ConnectionAttemptError } from "./model.ts";

export const RelayAutoAddPreferences = Schema.Struct({
  /**
   * When auto-add was turned on, or null while it is off. Only machines first linked to the
   * account after this are new; the relay keeps a machine's link time when it reconnects.
   */
  enabledSinceEpochMs: Schema.NullOr(Schema.Number),
  /** Machines the user removed from this client, which auto-add leaves alone. */
  dismissedEnvironmentIds: Schema.Array(EnvironmentId),
});
export type RelayAutoAddPreferences = typeof RelayAutoAddPreferences.Type;

export const DEFAULT_RELAY_AUTO_ADD_PREFERENCES: RelayAutoAddPreferences = {
  enabledSinceEpochMs: null,
  dismissedEnvironmentIds: [],
};

/** Whether this client adds machines that join the T3 Connect account without asking. */
export class RelayAutoAdd extends Context.Reference<{
  readonly get: Effect.Effect<RelayAutoAddPreferences>;
  readonly changes: Stream.Stream<RelayAutoAddPreferences>;
  readonly setEnabled: (enabled: boolean) => Effect.Effect<void, ConnectionAttemptError>;
  readonly setDismissed: (
    environmentId: EnvironmentId,
    dismissed: boolean,
  ) => Effect.Effect<void, ConnectionAttemptError>;
}>("@t3tools/client-runtime/connection/RelayAutoAdd", {
  defaultValue: () => ({
    get: Effect.succeed(DEFAULT_RELAY_AUTO_ADD_PREFERENCES),
    changes: Stream.succeed(DEFAULT_RELAY_AUTO_ADD_PREFERENCES),
    setEnabled: () =>
      Effect.fail(
        new ConnectionBlockedError({
          reason: "unsupported",
          ...translatableDetail(
            msg("Adding machines automatically is unavailable on this client."),
          ),
        }),
      ),
    setDismissed: () => Effect.void,
  }),
}) {}

export const makeRelayAutoAdd = Effect.fn("makeRelayAutoAdd")(function* (storage: {
  readonly read: Effect.Effect<RelayAutoAddPreferences, ConnectionAttemptError>;
  readonly write: (
    preferences: RelayAutoAddPreferences,
  ) => Effect.Effect<void, ConnectionAttemptError>;
}) {
  const preferences = yield* SubscriptionRef.make(yield* storage.read);
  const lock = yield* Semaphore.make(1);
  const update = (transform: (current: RelayAutoAddPreferences) => RelayAutoAddPreferences) =>
    lock.withPermits(1)(
      Effect.gen(function* () {
        const current = yield* SubscriptionRef.get(preferences);
        const next = transform(current);
        if (next === current) return;
        yield* storage.write(next);
        yield* SubscriptionRef.set(preferences, next);
      }),
    );
  return RelayAutoAdd.of({
    get: SubscriptionRef.get(preferences),
    changes: SubscriptionRef.changes(preferences),
    setEnabled: Effect.fn("RelayAutoAdd.setEnabled")(function* (enabled) {
      const now = yield* Clock.currentTimeMillis;
      yield* update((current) =>
        (current.enabledSinceEpochMs !== null) === enabled
          ? current
          : { ...current, enabledSinceEpochMs: enabled ? now : null },
      );
    }),
    setDismissed: Effect.fn("RelayAutoAdd.setDismissed")(function (environmentId, dismissed) {
      return update((current) => {
        const listed = current.dismissedEnvironmentIds.includes(environmentId);
        if (listed === dismissed) return current;
        return {
          ...current,
          dismissedEnvironmentIds: dismissed
            ? [...current.dismissedEnvironmentIds, environmentId]
            : current.dismissedEnvironmentIds.filter((id) => id !== environmentId),
        };
      });
    }),
  });
});

/**
 * Machines that joined the account since auto-add was turned on and that this client should add
 * now. Waits for each machine's health check so an incompatible server is never saved, as the Add
 * button does.
 */
export function relayEnvironmentsToAutoAdd(input: {
  readonly discovery: RelayEnvironmentDiscoveryState;
  readonly enabledSinceEpochMs: number;
  readonly savedEnvironmentIds: ReadonlySet<string>;
  readonly dismissedEnvironmentIds: ReadonlyArray<string>;
  readonly attemptedEnvironmentIds: ReadonlySet<string>;
}) {
  if (!input.discovery.listed) return [];
  return [...input.discovery.environments.values()].flatMap(
    ({ environment, availability, status }) => {
      const environmentId = environment.environmentId;
      if (
        !(Date.parse(environment.linkedAt) >= input.enabledSinceEpochMs) ||
        availability === "checking" ||
        input.savedEnvironmentIds.has(environmentId) ||
        input.dismissedEnvironmentIds.includes(environmentId) ||
        input.attemptedEnvironmentIds.has(environmentId)
      ) {
        return [];
      }
      const descriptor = Option.getOrNull(status)?.descriptor;
      if (
        descriptor !== undefined &&
        orchestrationProtocolCompatibilityError(descriptor) !== null
      ) {
        return [];
      }
      return [environment];
    },
  );
}
