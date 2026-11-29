// Surfaces: the page frame, panels, stat tiles, key/value lists, empty and loading states.
import { type JSX, Text, View } from "nsh";
import { Icon, type IconName } from "./icon";
import { enterValue } from "./motion";

/** A page: title row with actions, then content that comes in with a short fade. */
export function Page(props: { title: string; subtitle?: string; actions?: JSX.Element; children: JSX.Element }) {
  const t = enterValue();
  return (
    <View class="flex-1 bg-background">
      <View class="h-12 flex-row items-center gap-3 border-b border-border px-4">
        <View class="flex-1 flex-row items-baseline gap-2">
          <Text role="header" class="text-sm font-semibold text-foreground">
            {props.title}
          </Text>
          <If when={props.subtitle}>
            <Text class="text-xs text-muted-foreground truncate">
              {props.subtitle}
            </Text>
          </If>
        </View>
        {props.actions}
      </View>
      <View
        class="flex-1"
        style={{ opacity: t, transform: [{ translateY: t.interpolate({ inputRange: [0, 1], outputRange: [4, 0] }) }] }}
      >
        {props.children}
      </View>
    </View>
  );
}

/** A bordered panel with an optional header row; `flush` lets tables reach its edges. */
export function Panel(props: {
  title?: string;
  meta?: string;
  actions?: JSX.Element;
  flush?: boolean;
  class?: string;
  children: JSX.Element;
}) {
  return (
    <View class={`overflow-hidden rounded-(--radius-lg) border border-border bg-card ${props.class ?? ""}`}>
      <If when={props.title}>
        <View class="h-9 flex-row items-center gap-2 border-b border-border px-3">
          <Text class="text-xs font-semibold uppercase tracking-wide text-muted-foreground">{props.title}</Text>
          <If when={props.meta}>
            <Text class="flex-1 text-xs text-muted-foreground truncate">
              {props.meta}
            </Text>
          </If>
          <If when={!props.meta}>
            <View class="flex-1" />
          </If>
          {props.actions}
        </View>
      </If>
      <View class={props.flush ? "" : "p-3"}>{props.children}</View>
    </View>
  );
}

/** A figure with its label: the overview's tiles. */
export function Stat(props: { label: string; value: string; note?: string; tone?: "ok" | "warn" | "bad"; children?: JSX.Element }) {
  const ink = () => (props.tone === "bad" ? "text-bad" : props.tone === "warn" ? "text-warn" : "text-foreground");
  return (
    <View class="min-w-40 flex-1 gap-1 rounded-(--radius-lg) border border-border bg-card px-3 py-2.5">
      <Text class="text-xs text-muted-foreground truncate">
        {props.label}
      </Text>
      <View class="flex-row items-baseline gap-1.5">
        <Text class={`text-xl font-semibold tabular-nums ${ink()} truncate`}>
          {props.value}
        </Text>
        <If when={props.note}>
          <Text class="text-xs text-muted-foreground tabular-nums truncate">
            {props.note}
          </Text>
        </If>
      </View>
      {props.children}
    </View>
  );
}

/** Label / value pairs in two aligned columns; an empty value shows a dash. */
export function KeyValues(props: { rows: [string, string | number | boolean | null | undefined][] }) {
  const shown = (v: string | number | boolean | null | undefined) =>
    v == null || v === "" ? "—" : v === true ? "yes" : v === false ? "no" : String(v);
  return (
    <View class="gap-1.5">
      <Each of={props.rows} key={(r) => r[0]}>
        {(row) => (
          <View class="flex-row gap-3">
            <Text class="w-36 text-xs text-muted-foreground truncate">{row()[0]}</Text>
            <Text class="flex-1 text-xs text-foreground tabular-nums select-text">{shown(row()[1])}</Text>
          </View>
        )}
      </Each>
    </View>
  );
}

/** Nothing to show yet: an icon, a line and what to do. */
export function Empty(props: { icon: IconName; title: string; detail?: string; action?: JSX.Element }) {
  return (
    <View class="items-center justify-center gap-2 px-6 py-10">
      <Icon name={props.icon} size="lg" tone="muted" />
      <Text class="text-sm font-medium text-foreground">{props.title}</Text>
      <If when={props.detail}>
        <Text class="max-w-96 text-center text-xs text-muted-foreground">{props.detail}</Text>
      </If>
      {props.action}
    </View>
  );
}

/** A grey bar where text will be, while the first load runs. */
export function Skeleton(props: { class?: string }) {
  return <View class={`h-3 rounded-(--radius-sm) bg-muted animate-pulse motion-reduce:animate-none ${props.class ?? ""}`} />;
}

/** A thin rule between groups. */
export function Separator() {
  return <View class="h-px bg-border" />;
}

/** An error line under what failed. */
export function ErrorLine(props: { message: string }) {
  return (
    <View class="flex-row items-center gap-2 rounded-(--radius) bg-bad-tint px-3 py-2">
      <Icon name="triangle-alert" size="sm" tone="bad" />
      <Text class="flex-1 text-xs text-bad select-text">
        {props.message}
      </Text>
    </View>
  );
}
