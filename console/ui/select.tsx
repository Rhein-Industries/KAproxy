// A select over `nsh/base`'s: the trigger, popup and rows in the console's look.
import { Text, View } from "nsh";
import { Select as BaseSelect } from "nsh/base";
import { Icon } from "./icon";

export type Option = { value: string; title: string; disabled?: boolean };

export function Select(props: {
  label: string;
  options: Option[];
  value: string | null;
  onChange: (value: string) => void;
  placeholder?: string;
  width?: "sm" | "md" | "full";
}) {
  const title = () => props.options.find((o) => o.value === props.value)?.title;
  const width = () => (props.width === "full" ? "self-stretch" : props.width === "sm" ? "w-32" : "w-48");
  return (
    <BaseSelect
      items={props.options}
      value={props.value}
      onChange={({ value }) => value != null && props.onChange(value)}
      accessibilityLabel={props.label}
      offset={4}
      popupClass="rounded-(--radius-lg) border border-border bg-popover p-1 shadow-md"
      backdropClass="bg-scrim"
      itemClass="rounded-(--radius-sm) px-2 py-1 text-xs text-popover-foreground focus:bg-accent selected:font-semibold disabled:opacity-50"
      trigger={
        <View
          class={`h-8 flex-row items-center justify-between gap-2 rounded-(--radius) border border-input bg-card px-2.5 transition-colors duration-150 hover:bg-accent focus-visible:ring-2 focus-visible:ring-ring ${width()}`}
        >
          <Text class={`text-sm truncate ${props.value ? "text-foreground" : "text-muted-foreground"}`}>
            {title() ?? props.placeholder ?? "Choose"}
          </Text>
          <Icon name="chevron-down" size="sm" tone="muted" />
        </View>
      }
    />
  );
}
