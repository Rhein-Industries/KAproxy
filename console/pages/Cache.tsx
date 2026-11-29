// Cache: the exact and semantic caches' size and hit ratio, each alias's cache settings, and a clear button.
import { Scroll, View } from "nsh";
import { Badge, Button, Cell, DataGrid, Empty, KeyValues, Meter, Page, Panel, Row, Stat, type Column } from "../ui";
import { bytes, duration, num, pct } from "../format";
import { api } from "../api";
import { gatewayConfig, gatewayStatus, metricTotals, withConnection } from "../store";
import { confirmAndRun, RefreshAction } from "./shared";

const COLUMNS: Column[] = [
  { title: "Model", width: "grow" },
  { title: "TTL", width: "sm", numeric: true },
  { title: "Scope", width: "sm" },
  { title: "Streams", width: "sm" },
  { title: "Semantic", width: "xl" },
];

export function Cache() {
  const cache = () => gatewayStatus()?.cache;
  const store = () => gatewayConfig()?.cache;
  const cached = () => Object.entries(gatewayConfig()?.models ?? {}).filter(([, m]) => m.cache);
  const hits = () => metricTotals()?.cacheHits ?? 0;
  const requests = () => metricTotals()?.requests ?? 0;
  const clear = () =>
    confirmAndRun({
      title: "Clear the response cache?",
      message: "Every cached response on this instance and its semantic index are dropped. Requests go upstream until the cache fills again.",
      confirm: "Clear cache",
      destructive: true,
      run: () => withConnection((c) => api.clearCache(c)),
      done: "Cache cleared",
    });

  return (
    <Page
      title="Cache"
      subtitle="Exact-match and semantic response cache"
      actions={
        <View class="flex-row items-center gap-2">
          <Button label="Clear cache" icon="trash" size="sm" variant="outline" onPress={() => void clear()} />
          <RefreshAction />
        </View>
      }
    >
      <Scroll class="flex-1">
        <View class="gap-3 p-4">
          <View class="flex-row flex-wrap gap-3">
            <Stat label="Hit ratio" value={pct(requests() > 0 ? hits() / requests() : null)} note={`${num(hits())} hits`} />
            <Stat label="Entries" value={num(cache()?.entries ?? 0)} note={bytes(cache()?.bytes ?? 0)}>
              <Meter value={(cache()?.bytes ?? 0) / Math.max(1, store()?.max_bytes ?? 1)} label="Response cache memory used" caption={bytes(store()?.max_bytes)} tone="info" />
            </Stat>
            <Stat label="Semantic index" value={num(cache()?.semantic.entries ?? 0)} note={bytes(cache()?.semantic.bytes ?? 0)}>
              <Meter
                value={(cache()?.semantic.bytes ?? 0) / Math.max(1, store()?.semantic.max_bytes ?? 1)}
                label="Semantic index memory used"
                caption={bytes(store()?.semantic.max_bytes)}
                tone="info"
              />
            </Stat>
            <If when={cache()?.semantic.redis}>
              {(r) => <Stat label="Shared through Redis" value={r().connected ? "Connected" : "Disconnected"} tone={r().connected ? undefined : "bad"} note={`${num(r().received)} received · ${r().errors} errors`} />}
            </If>
          </View>

          <Panel title="Cached models" flush>
            <If when={cached().length > 0} else={<Empty icon="database" title="No model has a cache" detail="Set cache: { ttl: 10m } on a model alias to turn it on." />}>
              <DataGrid label="Cached models" columns={COLUMNS}>
                <Each of={cached()} key={(m) => m[0]}>
                  {(m) => (
                    <Row>
                      <Cell width="grow" mono text={m()[0]} />
                      <Cell width="sm" numeric text={duration(m()[1].cache!.ttl_s)} />
                      <Cell width="sm">
                        <Badge label={m()[1].cache!.scope} />
                      </Cell>
                      <Cell width="sm" muted text={m()[1].cache!.streams ? "cached" : "not cached"} />
                      <Cell
                        width="xl"
                        muted
                        text={m()[1].cache!.semantic ? `${m()[1].cache!.semantic!.embedding_model} ≥ ${m()[1].cache!.semantic!.threshold} (${m()[1].cache!.semantic!.embed})` : "off"}
                      />
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </If>
          </Panel>

          <Panel title="Limits">
            <KeyValues
              rows={[
                ["Max memory", bytes(store()?.max_bytes)],
                ["Max entry", bytes(store()?.max_entry_bytes)],
                ["Semantic max", bytes(store()?.semantic.max_bytes)],
                ["Semantic sharing", store()?.semantic.redis ? "Redis" : "this instance only"],
              ]}
            />
          </Panel>
        </View>
      </Scroll>
    </Page>
  );
}
