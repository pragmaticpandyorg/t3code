import { createRelayEnvironmentDiscoveryAtoms } from "@t3tools/client-runtime/state/relay";
import { runAtomCommand } from "@t3tools/client-runtime/state/runtime";

import { connectionAtomRuntime } from "../connection/runtime";
import { appAtomRegistry } from "../rpc/atomRegistry";

export const relayEnvironmentDiscovery: ReturnType<typeof createRelayEnvironmentDiscoveryAtoms> =
  createRelayEnvironmentDiscoveryAtoms(connectionAtomRuntime);

/** With auto-add on, picks up machines that joined the account so their projects can appear. */
export function checkForNewRelayMachines(): void {
  void runAtomCommand(appAtomRegistry, relayEnvironmentDiscovery.checkForNewMachines, undefined, {
    reportFailure: false,
  });
}
