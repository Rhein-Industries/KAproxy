// A sparkline of a short series, drawn natively by `nsh/base/plot`.
import { Area, Line, Plot } from "nsh/base/plot";

const STROKE = { primary: "stroke-chart-1", ok: "stroke-chart-2", warn: "stroke-chart-3", bad: "stroke-chart-4" } as const;
const FILL = { primary: "fill-chart-1/15", ok: "fill-chart-2/15", warn: "fill-chart-3/15", bad: "fill-chart-4/15" } as const;

export function Sparkline(props: { values: number[]; label: string; tone?: keyof typeof STROKE }) {
  const rows = () => props.values.map((v, i) => ({ i, v }));
  const max = () => Math.max(1e-9, ...props.values);
  return (
    <Plot
      data={rows()}
      y="v"
      yScale={{ type: "linear", domain: [0, max()] }}
      accessibilityLabel={props.label}
      class="h-8 self-stretch"
    >
      <Area class={FILL[props.tone ?? "primary"]} />
      <Line class={`${STROKE[props.tone ?? "primary"]} stroke-[1.5]`} />
    </Plot>
  );
}
