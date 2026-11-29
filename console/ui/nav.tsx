// The sidebar's rows: one per page, the current one lit.
import { Text } from "nsh";
import { Button } from "nsh/base";
import { Icon, type IconName } from "./icon";

export function NavItem(props: { icon: IconName; label: string; selected: boolean; onPress: () => void; count?: number | null }) {
  return (
    <Button
      onPress={props.onPress}
      selected={props.selected}
      accessibilityLabel={props.label}
      class="group h-8 flex-row items-center gap-2 rounded-(--radius) px-2 transition-colors duration-150 hover:bg-sidebar-accent selected:bg-sidebar-accent focus-visible:ring-2 focus-visible:ring-ring"
    >
      <Icon name={props.icon} size="md" tone={props.selected ? "default" : "muted"} />
      <Text class="flex-1 text-sm text-sidebar-foreground group-selected:font-medium group-selected:text-sidebar-accent-foreground truncate">
        {props.label}
      </Text>
      <If when={props.count != null}>
        <Text class="text-[11px] text-muted-foreground tabular-nums">{String(props.count)}</Text>
      </If>
    </Button>
  );
}
