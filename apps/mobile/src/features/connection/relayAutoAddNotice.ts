import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";
import { AsyncResult } from "effect/reactivity";
import { msg } from "gt-react-native";

import * as Dialog from "../../components/ui/Dialog";
import { environmentCatalog } from "../../connection/catalog";
import { m } from "../../i18n/messages";
import { appAtomRegistry } from "../../state/atom-registry";
import { relayEnvironmentDiscovery } from "../../state/relay";

/** Says when auto-add saved a machine, so an unexpected one is seen and can be removed. */
export function installRelayAutoAddNotice(): () => void {
  return appAtomRegistry.subscribe(relayEnvironmentDiscovery.autoAddedAtom, (result) => {
    const environment = AsyncResult.getOrElse(result, () => null);
    if (environment === null) return;
    Dialog.confirm({
      title: m(msg("Added {machine} automatically", { machine: environment.label })),
      message: m(
        msg(
          "It joined your T3 Connect account, so this device added it. Remove it if you don't recognize it.",
        ),
      ),
      cancelText: m(msg("Keep", { $context: "keeps an automatically added machine" })),
      confirmText: m(msg("Remove", { $context: "verb, removes a machine from this device" })),
      destructive: true,
      onConfirm: () => {
        void runAtomCommand(appAtomRegistry, environmentCatalog.remove, environment.environmentId, {
          label: "remove auto-added environment",
        });
      },
    });
  });
}
