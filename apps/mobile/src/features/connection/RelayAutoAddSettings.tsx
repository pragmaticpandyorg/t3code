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
  const label = gt("Add T3 Connect machines automatically");
  return (
    <View className="mt-5">
      <SettingsSection
        footer={gt(
          "Add machines on your T3 Connect account to this device when they appear. Machines you remove stay removed.",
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
