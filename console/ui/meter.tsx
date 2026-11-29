// A thin meter: how much of a budget or capacity is left (or used).
import { Text, View } from "nsh";
import { Progress } from "nsh/base";

const FILL = { ok: "bg-ok", warn: "bg-warn", bad: "bg-bad", info: "bg-primary" } as const;

/** `value` is a share from 0 to 1. Tone follows `tone`, else thresholds on what is used. */
export function Meter(props: { value: number; label: string; caption?: string; tone?: keyof typeof FILL; width?: "sm" | "full" }) {
  const pct = () => Math.max(0, Math.min(100, props.value * 100));
  const tone = () => props.tone ?? (pct() >= 90 ? "bad" : pct() >= 70 ? "warn" : "ok");
  return (
    <Progress
      value={pct()}
      accessibilityLabel={props.label}
      class={`flex-row items-center gap-2 ${props.width === "sm" ? "w-32" : "flex-1"}`}
      trackClass="h-1.5 flex-1 overflow-hidden rounded-full bg-track"
      indicatorClass={`h-full rounded-full transition-all duration-300 motion-reduce:transition-none ${FILL[tone()]}`}
    >
      <If when={props.caption}>
        <Text class="w-14 text-right text-[11px] text-muted-foreground tabular-nums truncate">
          {props.caption}
        </Text>
      </If>
    </Progress>
  );
}
