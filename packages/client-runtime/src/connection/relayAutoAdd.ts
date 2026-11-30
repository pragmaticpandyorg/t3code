import { msg } from "gt-i18n";
import { translatableDetail } from "../errors/translatable.ts";
import { EnvironmentId } from "@t3tools/contracts";
import type { RelayClientEnvironmentRecord } from "@t3tools/contracts/relay";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as PubSub from "effect/PubSub";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";

import type { RelayEnvironmentDiscoveryState } from "../relay/discovery.ts";
import { orchestrationProtocolCompatibilityError } from "./compatibility.ts";
import { ConnectionBlockedError, type ConnectionAttemptError } from "./model.ts";

export const RelayAutoAddFlags = Schema.Struct({
  enabled: Schema.Boolean,
  /**
   * The account whose machines were recorded as already there. Turning auto-add on clears it, and
   * signing in to another account no longer matches it, so that account's machines are recorded
   * rather than added.
   */
  baselineAccountId: Schema.NullOr(Schema.String),
});
export type RelayAutoAddFlags = typeof RelayAutoAddFlags.Type;

export interface RelayAutoAddPreferences extends RelayAutoAddFlags {
  /** Machines auto-add has handled: already there, added once, or removed by the user. */
  readonly ignoredEnvironmentIds: ReadonlyArray<EnvironmentId>;
}

export const DEFAULT_RELAY_AUTO_ADD_PREFERENCES: RelayAutoAddPreferences = {
  enabled: false,
  baselineAccountId: null,
  ignoredEnvironmentIds: [],
};

export interface RelayAutoAddStorage {
  readonly read: Effect.Effect<RelayAutoAddPreferences, ConnectionAttemptError>;
  readonly setFlags: (flags: RelayAutoAddFlags) => Effect.Effect<void, ConnectionAttemptError>;
  /** One record per machine, so a stale writer cannot drop another writer's entries. */
  readonly setIgnored: (
    environmentIds: ReadonlyArray<EnvironmentId>,
    ignored: boolean,
  ) => Effect.Effect<void, ConnectionAttemptError>;
  /** Signals a change made elsewhere, such as another browser tab. */
  readonly externalChanges?: Stream.Stream<void>;
}

/** Whether this client adds machines that join the T3 Connect account without asking. */
export class RelayAutoAdd extends Context.Reference<{
  readonly get: Effect.Effect<RelayAutoAddPreferences>;
  readonly changes: Stream.Stream<RelayAutoAddPreferences>;
  readonly setEnabled: (enabled: boolean) => Effect.Effect<void, ConnectionAttemptError>;
  readonly completeBaseline: (
    accountId: string,
    environmentIds: ReadonlyArray<EnvironmentId>,
  ) => Effect.Effect<void, ConnectionAttemptError>;
  /**
   * Marks a new machine handled and succeeds with whether this client did so first, so only one of
   * several open tabs adds it and says so.
   */
  readonly claim: (environmentId: EnvironmentId) => Effect.Effect<boolean, ConnectionAttemptError>;
  readonly setIgnored: (
    environmentId: EnvironmentId,
    ignored: boolean,
  ) => Effect.Effect<void, ConnectionAttemptError>;
  /** Machines this client just added on its own, so the UI can say so and offer a way back. */
  readonly added: Stream.Stream<RelayClientEnvironmentRecord>;
  readonly reportAdded: (environment: RelayClientEnvironmentRecord) => Effect.Effect<void>;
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
    completeBaseline: () => Effect.void,
    claim: () => Effect.succeed(false),
    setIgnored: () => Effect.void,
    added: Stream.empty,
    reportAdded: () => Effect.void,
  }),
}) {}

export const makeRelayAutoAdd = Effect.fn("makeRelayAutoAdd")(function* (
  storage: RelayAutoAddStorage,
) {
  const preferences = yield* SubscriptionRef.make(yield* storage.read);
  const added = yield* PubSub.unbounded<RelayClientEnvironmentRecord>();
  const lock = yield* Semaphore.make(1);
  const reload = storage.read.pipe(
    Effect.flatMap((next) => SubscriptionRef.set(preferences, next)),
  );
  // Each write decides from storage rather than memory, so another tab's change is never undone.
  const locked = <E>(effect: Effect.Effect<void, E>) =>
    lock.withPermits(1)(effect.pipe(Effect.andThen(reload)));

  if (storage.externalChanges !== undefined) {
    yield* storage.externalChanges.pipe(
      Stream.runForEach(() =>
        lock
          .withPermits(1)(reload)
          .pipe(
            Effect.catch((error) =>
              Effect.logWarning("Could not reload T3 Connect auto-add preferences.", { error }),
            ),
          ),
      ),
      // Listen before returning, so a change made right after startup is not missed.
      Effect.forkScoped({ startImmediately: true }),
    );
  }

  return RelayAutoAdd.of({
    get: SubscriptionRef.get(preferences),
    changes: SubscriptionRef.changes(preferences),
    setEnabled: Effect.fn("RelayAutoAdd.setEnabled")(function (enabled) {
      return locked(
        Effect.gen(function* () {
          if ((yield* storage.read).enabled === enabled) return;
          yield* storage.setFlags({ enabled, baselineAccountId: null });
        }),
      );
    }),
    completeBaseline: Effect.fn("RelayAutoAdd.completeBaseline")(
      function (accountId, environmentIds) {
        return locked(
          Effect.gen(function* () {
            const current = yield* storage.read;
            if (!current.enabled || current.baselineAccountId === accountId) return;
            yield* storage.setIgnored(environmentIds, true);
            yield* storage.setFlags({ enabled: true, baselineAccountId: accountId });
          }),
        );
      },
    ),
    claim: Effect.fn("RelayAutoAdd.claim")(function* (environmentId) {
      let claimed = false;
      yield* locked(
        Effect.gen(function* () {
          if ((yield* storage.read).ignoredEnvironmentIds.includes(environmentId)) return;
          yield* storage.setIgnored([environmentId], true);
          claimed = true;
        }),
      );
      return claimed;
    }),
    setIgnored: Effect.fn("RelayAutoAdd.setIgnored")(function (environmentId, ignored) {
      return locked(storage.setIgnored([environmentId], ignored));
    }),
    added: Stream.fromPubSub(added),
    reportAdded: Effect.fn("RelayAutoAdd.reportAdded")(function* (environment) {
      yield* PubSub.publish(added, environment);
    }),
  });
});

/**
 * Machines that joined the account after auto-add was turned on and that this client should add
 * now. Waits for each machine's health check so an incompatible server is never saved, as the Add
 * button does.
 */
export function relayEnvironmentsToAutoAdd(input: {
  readonly discovery: RelayEnvironmentDiscoveryState;
  readonly savedEnvironmentIds: ReadonlySet<string>;
  readonly ignoredEnvironmentIds: ReadonlyArray<string>;
  readonly attemptedEnvironmentIds: ReadonlySet<string>;
}) {
  if (!input.discovery.listed) return [];
  return [...input.discovery.environments.values()].flatMap(
    ({ environment, availability, status }) => {
      const environmentId = environment.environmentId;
      if (
        availability === "checking" ||
        input.savedEnvironmentIds.has(environmentId) ||
        input.ignoredEnvironmentIds.includes(environmentId) ||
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
