import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { AsyncResult } from "effect/reactivity";
import { msg } from "gt-react";

import { toastManager } from "../components/ui/toast";
import { environmentCatalog } from "../connection/catalog";
import { m } from "../i18n/messages";
import { appAtomRegistry } from "../rpc/atomRegistry";
import { relayEnvironmentDiscovery } from "../state/relay";

/** Says when auto-add saved a machine, so an unexpected one is seen and can be removed. */
export function startRelayAutoAddNotices(): void {
  appAtomRegistry.subscribe(relayEnvironmentDiscovery.autoAddedAtom, (result) => {
    const environment = AsyncResult.getOrElse(result, () => null);
    if (environment === null) return;
    const id = toastManager.add({
      type: "info",
      title: m(msg("Added {machine} automatically", { machine: environment.label })),
      description: m(
        msg(
          "It joined your T3 Connect account, so this device added it. Remove it if you don't recognize it.",
        ),
      ),
      actionProps: {
        children: m(msg("Remove", { $context: "verb, removes a machine from this device" })),
        onClick: () => {
          toastManager.close(id);
          void runAtomCommand(
            appAtomRegistry,
            environmentCatalog.remove,
            environment.environmentId,
            {
              label: "remove auto-added environment",
            },
          );
        },
      },
    });
  });
}
