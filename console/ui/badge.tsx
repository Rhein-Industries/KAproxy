// Small status marks: a badge (a word in a tinted capsule) and a dot.
import { Text, View } from "nsh";

export type Tone = "neutral" | "ok" | "warn" | "bad" | "info";

const FILL: Record<Tone, string> = {
  neutral: "bg-muted",
  ok: "bg-ok-tint",
  warn: "bg-warn-tint",
  bad: "bg-bad-tint",
  info: "bg-info-tint",
};
const INK: Record<Tone, string> = {
  neutral: "text-muted-foreground",
  ok: "text-ok",
  warn: "text-warn",
  bad: "text-bad",
  info: "text-info",
};
const DOT: Record<Tone, string> = {
  neutral: "bg-muted-foreground",
  ok: "bg-ok",
  warn: "bg-warn",
  bad: "bg-bad",
  info: "bg-info",
};

export function Badge(props: { label: string; tone?: Tone; mono?: boolean }) {
  const tone = () => props.tone ?? "neutral";
  return (
    <View class={`h-5 self-start justify-center rounded-(--radius-sm) px-1.5 transition-colors duration-150 ${FILL[tone()]}`}>
      <Text class={`text-[11px] font-medium ${props.mono ? "font-mono" : ""} ${INK[tone()]} truncate`}>
        {props.label}
      </Text>
    </View>
  );
}

/** A status dot; `label` is what screen readers hear. */
export function Dot(props: { tone: Tone; label: string }) {
  return (
    <View
      accessibilityLabel={props.label}
      class={`size-2 rounded-full transition-colors duration-150 ${DOT[props.tone]}`}
    />
  );
}
