// Buttons: one press feedback, focus ring and disabled look for the whole console.
import { type JSX, Text, View } from "nsh";
import { Button as BaseButton, Tooltip } from "nsh/base";
import { Icon, type IconName, type IconTone } from "./icon";

export type ButtonVariant = "primary" | "secondary" | "outline" | "ghost" | "danger";
export type ButtonSize = "sm" | "md";

const FRAME: Record<ButtonVariant, string> = {
  primary: "bg-primary hover:bg-primary/90 active:bg-primary/80",
  secondary: "bg-secondary hover:bg-accent active:bg-accent/80",
  outline: "border border-input bg-card hover:bg-accent active:bg-accent/80",
  ghost: "hover:bg-accent active:bg-accent/80",
  danger: "bg-destructive hover:bg-destructive/90 active:bg-destructive/80",
};
const LABEL: Record<ButtonVariant, string> = {
  primary: "text-primary-foreground",
  secondary: "text-secondary-foreground",
  outline: "text-foreground",
  ghost: "text-foreground",
  danger: "text-destructive-foreground",
};
const GLYPH: Record<ButtonVariant, IconTone> = {
  primary: "onPrimary",
  secondary: "default",
  outline: "default",
  ghost: "muted",
  danger: "onPrimary",
};
const SIZE: Record<ButtonSize, string> = {
  sm: "h-7 gap-1.5 px-2.5",
  md: "h-8 gap-2 px-3",
};

const BASE =
  "flex-row items-center justify-center rounded-(--radius) transition-colors duration-150 focus-visible:ring-2 focus-visible:ring-ring disabled:opacity-50";

/** What a hint over a control looks like. */
export function Hint(props: { text: string }) {
  return (
    <Tooltip placement="bottom" class="rounded-(--radius-sm) border border-border bg-popover px-2 py-1 shadow-md">
      <Text class="text-xs text-popover-foreground">{props.text}</Text>
    </Tooltip>
  );
}

export function Button(props: {
  label: string;
  onPress?: () => void;
  variant?: ButtonVariant;
  size?: ButtonSize;
  icon?: IconName;
  disabled?: boolean;
  busy?: boolean;
  hint?: string;
  testID?: string;
}) {
  const variant = () => props.variant ?? "secondary";
  return (
    <BaseButton
      onPress={props.onPress}
      disabled={props.disabled || props.busy}
      busy={props.busy}
      testID={props.testID}
      tooltip={props.hint ? <Hint text={props.hint} /> : undefined}
      class={`${BASE} ${SIZE[props.size ?? "md"]} ${FRAME[variant()]}`}
    >
      <If when={props.icon}>
        <Icon name={props.busy ? "refresh-cw" : props.icon!} size="sm" tone={GLYPH[variant()]} />
      </If>
      <Text class={`text-sm font-medium ${LABEL[variant()]} truncate`}>
        {props.label}
      </Text>
    </BaseButton>
  );
}

/** A square button with only an icon: its `label` is the hint and what screen readers say. */
export function IconButton(props: {
  icon: IconName;
  label: string;
  onPress?: () => void;
  variant?: "ghost" | "outline";
  size?: ButtonSize;
  disabled?: boolean;
  selected?: boolean;
  testID?: string;
}) {
  return (
    <BaseButton
      onPress={props.onPress}
      disabled={props.disabled}
      selected={props.selected}
      accessibilityLabel={props.label}
      testID={props.testID}
      tooltip={<Hint text={props.label} />}
      class={`${BASE} ${props.size === "sm" ? "size-7" : "size-8"} ${FRAME[props.variant ?? "ghost"]} selected:bg-accent`}
    >
      <Icon name={props.icon} size="md" tone="muted" />
    </BaseButton>
  );
}

/** A row of buttons with the console's spacing. */
export function ButtonRow(props: { children: JSX.Element }) {
  return <View class="flex-row items-center gap-2">{props.children}</View>;
}
