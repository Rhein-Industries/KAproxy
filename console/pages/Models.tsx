// Models: one panel per alias, with its scheduler, queues by QoS class and every target's health.
import { Scroll, Text, View } from "nsh";
import { Badge, Cell, DataGrid, Dot, Empty, KeyValues, Meter, Page, Panel, Row, type Column } from "../ui";
import { ms, num, pct, usd } from "../format";
import type { ModelConfig, PoolStatus } from "../api";
import { gatewayConfig, gatewayStatus, metricTotals } from "../store";
import { RefreshAction } from "./shared";

const TARGET_COLUMNS: Column[] = [
  { title: "Target", width: "grow" },
  { title: "Tier", width: "xs", numeric: true },
  { title: "Weight", width: "xs", numeric: true },
  { title: "Health", width: "sm" },
  { title: "TTFT (EWMA)", width: "sm", numeric: true },
  { title: "Errors", width: "sm", numeric: true },
  { title: "In flight", width: "sm", numeric: true },
  { title: "Price in / out", width: "md", numeric: true },
  { title: "Quota left", width: "lg" },
];

const CLASSES = ["interactive", "standard", "batch", "background"] as const;

export function Models() {
  const pools = () => Object.entries(gatewayStatus()?.pools ?? {});
  return (
    <Page title="Models" subtitle="Pools, routing and upstream health" actions={<RefreshAction />}>
      <Scroll class="flex-1">
        <View class="gap-3 p-4">
          <If when={pools().length > 0} else={<Empty icon="layers" title="No models configured" detail="Add aliases under models: in the config file." />}>
            <Each of={pools()} key={(p) => p[0]}>
              {(p) => <PoolPanel alias={p()[0]} pool={p()[1]} config={gatewayConfig()?.models[p()[0]] ?? null} />}
            </Each>
          </If>
        </View>
      </Scroll>
    </Page>
  );
}

function PoolPanel(props: { alias: string; pool: PoolStatus; config: ModelConfig | null }) {
  const traffic = () => metricTotals()?.byModel[props.alias];
  const healthy = () => props.pool.targets.filter((t) => t.healthy).length;
  const price = (id: string) => {
    const [provider, ...rest] = id.split("/");
    const model = rest.join("/");
    return props.config?.targets.find((t) => t.provider === provider && t.model === model)?.price ?? null;
  };
  return (
    <Panel
      title={props.alias}
      meta={`${props.pool.strategy} · ${healthy()}/${props.pool.targets.length} healthy${props.pool.degrade_to ? ` · degrades to ${props.pool.degrade_to}` : ""}`}
      flush
      actions={
        <View class="flex-row gap-1.5">
          <If when={props.config?.cache}>
            <Badge label={props.config!.cache!.semantic ? "semantic cache" : "cache"} tone="info" />
          </If>
          <If when={props.config?.adaptive}>
            <Badge label="adaptive" tone="info" />
          </If>
          <If when={props.config?.hedge_after_ms}>
            <Badge label={`hedge ${props.config!.hedge_after_ms} ms`} tone="info" />
          </If>
        </View>
      }
    >
      <View class="flex-row flex-wrap gap-x-6 gap-y-2 border-b border-border px-3 py-2.5">
        <View class="min-w-56 flex-1 gap-1.5">
          <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Capacity</Text>
          <If when={props.pool.limit != null} else={<Text class="text-xs text-muted-foreground">No max_inflight: requests are never queued.</Text>}>
            <Meter
              value={(props.pool.inflight ?? 0) / Math.max(1, props.pool.limit ?? 1)}
              label={`${props.alias} slots in use`}
              caption={`${props.pool.inflight ?? 0}/${props.pool.limit}`}
            />
          </If>
          <View class="flex-row gap-3">
            <Each of={[...CLASSES]}>
              {(c) => (
                <Text class="text-[11px] text-muted-foreground tabular-nums">
                  {c()} <Text class="text-foreground">{String(props.pool.queued?.[c()] ?? 0)}</Text>
                </Text>
              )}
            </Each>
          </View>
        </View>
        <View class="min-w-56 flex-1">
          <KeyValues
            rows={[
              ["Requests", num(traffic()?.requests ?? 0)],
              ["Errors", `${num(traffic()?.errors ?? 0)} (${pct(traffic() && traffic()!.requests > 0 ? traffic()!.errors / traffic()!.requests : 0)})`],
              ["Spend", usd(traffic()?.usd ?? 0)],
              ["Max attempts", props.config?.max_attempts],
            ]}
          />
        </View>
      </View>
      <DataGrid label={`Targets of ${props.alias}`} columns={TARGET_COLUMNS}>
        <Each of={props.pool.targets} key={(t) => t.id}>
          {(t) => (
            <Row>
              <Cell width="grow">
                <Text class="text-xs font-mono text-foreground truncate">{t().id}</Text>
              </Cell>
              <Cell width="xs" numeric text={String(t().tier)} />
              <Cell width="xs" numeric text={String(t().weight)} />
              <Cell width="sm">
                <View class="flex-row items-center gap-1.5">
                  <Dot tone={t().healthy ? "ok" : "bad"} label={t().healthy ? "Healthy" : "Circuit open"} />
                  <Text class="text-xs text-foreground">{t().healthy ? "healthy" : "open"}</Text>
                </View>
              </Cell>
              <Cell width="sm" numeric text={ms(t().ewma_ttft_ms)} />
              <Cell width="sm" numeric text={pct(t().error_rate)} />
              <Cell width="sm" numeric text={String(t().inflight)} />
              <Cell
                width="md"
                numeric
                muted
                text={price(t().id) ? `$${price(t().id)!.input_per_mtok} / $${price(t().id)!.output_per_mtok}` : "—"}
              />
              <Cell width="lg">
                <Meter value={t().quota_remaining} label={`Provider quota left for ${t().id}`} caption={pct(t().quota_remaining, 0)} tone={t().quota_remaining < 0.1 ? "bad" : t().quota_remaining < 0.3 ? "warn" : "ok"} />
              </Cell>
            </Row>
          )}
        </Each>
      </DataGrid>
    </Panel>
  );
}
