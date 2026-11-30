import { useAtomValue } from "@effect/atom-react";
import { useGT } from "gt-react-native";
import { View } from "react-native";

import { ListRowLayout } from "../../components/ui/ListRowLayout";
import { ThemedSwitch } from "../../components/ui/ThemedSwitch";
import { hasCloudPublicConfig } from "../cloud/publicConfig";
import { relayEnvironmentDiscovery } from "../../state/relay";
import { useAtomCommand } from "../../state/use-atom-command";
import { SettingsSection } from "../settings/components/SettingsSection";

export function RelayAutoAddSettings() {
  const gt = useGT();
  const enabled = useAtomValue(relayEnvironmentDiscovery.autoAddEnabledAtom);
  const setEnabled = useAtomCommand(relayEnvironmentDiscovery.setAutoAddEnabled);
  if (!hasCloudPublicConfig()) return null;
  const label = gt("Add new T3 Connect machines automatically");
  return (
    <View className="mt-5">
      <SettingsSection
        footer={gt(
          "When a new machine joins your T3 Connect account, add it to this device. Machines already on the account, and ones you remove, are left for you to add.",
        )}
      >
        <ListRowLayout
          label={label}
          accessory={
            <ThemedSwitch
              accessibilityLabel={label}
              style={{ alignSelf: "center" }}
              value={enabled}
              onValueChange={(value) => void setEnabled(value)}
            />
          }
        />
      </SettingsSection>
    </View>
  );
}
