// Overview: live traffic, errors, spend and cache at a glance, then pools and the busiest apps.
import { Scroll, Text, View } from "nsh";
import { Button, Cell, DataGrid, Dot, Empty, Meter, Page, Panel, Row, Sparkline, Stat, type Column } from "../ui";
import { duration, left, num, pct, rate, usd } from "../format";
import { currentRates, gatewayConfig, gatewayInfo, gatewayStatus, goTo, metricTotals, rateHistory } from "../store";
import { RefreshAction } from "./shared";

const POOL_COLUMNS: Column[] = [
  { title: "Model", width: "grow" },
  { title: "Strategy", width: "md" },
  { title: "Targets", width: "sm", numeric: true },
  { title: "In flight", width: "sm", numeric: true },
  { title: "Queued", width: "sm", numeric: true },
  { title: "Requests", width: "sm", numeric: true },
  { title: "Errors", width: "sm", numeric: true },
];

const APP_COLUMNS: Column[] = [
  { title: "App", width: "grow" },
  { title: "Requests", width: "sm", numeric: true },
  { title: "Errors", width: "sm", numeric: true },
  { title: "Tokens", width: "sm", numeric: true },
  { title: "Spend", width: "sm", numeric: true },
  { title: "Tokens left", width: "lg" },
];

export function Overview() {
  const r = () => currentRates();
  const t = () => metricTotals();
  const errRate = () => (r() && r()!.rps > 0 ? r()!.eps / r()!.rps : t() && t()!.requests > 0 ? t()!.errors / t()!.requests : 0);
  const hitRate = () => (t() && t()!.requests > 0 ? t()!.cacheHits / t()!.requests : null);
  const pools = () => Object.entries(gatewayStatus()?.pools ?? {});
  const apps = () =>
    Object.entries(t()?.byApp ?? {})
      .sort((a, b) => b[1].requests - a[1].requests)
      .slice(0, 8);
  const appLimit = (key: string) => {
    const [tenant, app] = key.split("/");
    return gatewayConfig()?.tenants.find((x) => x.id === tenant)?.apps.find((a) => a.id === app)?.limits ?? null;
  };
  const queued = (q: { interactive: number; standard: number; batch: number; background: number } | null) =>
    q ? q.interactive + q.standard + q.batch + q.background : 0;

  return (
    <Page
      title="Overview"
      subtitle={gatewayInfo() ? `v${gatewayInfo()!.version} · up ${duration(gatewayInfo()!.uptime_s)} · ${gatewayInfo()!.listen}` : undefined}
      actions={<RefreshAction />}
    >
      <Scroll class="flex-1">
        <View class="gap-3 p-4">
          <View class="flex-row flex-wrap gap-3">
            <Stat label="Requests / s" value={rate(r()?.rps ?? 0)} note={t() ? `${num(t()!.requests)} total` : undefined}>
              <Sparkline values={rateHistory().map((x) => x.rps)} label="Requests per second, last three minutes" />
            </Stat>
            <Stat
              label="Error rate"
              value={pct(errRate())}
              note={t() ? `${num(t()!.errors)} errors` : undefined}
              tone={errRate() > 0.05 ? "bad" : errRate() > 0.01 ? "warn" : undefined}
            >
              <Sparkline values={rateHistory().map((x) => x.eps)} label="Errors per second, last three minutes" tone="bad" />
            </Stat>
            <Stat label="Tokens / s" value={rate(r()?.tps ?? 0)} note={t() ? `${num(t()!.tokensIn)} in · ${num(t()!.tokensOut)} out` : undefined}>
              <Sparkline values={rateHistory().map((x) => x.tps)} label="Tokens per second, last three minutes" tone="ok" />
            </Stat>
            <Stat label="Spend" value={usd(t()?.usd ?? 0)} note={r() ? `${usd(r()!.usdPerHour)}/h` : undefined}>
              <Sparkline values={rateHistory().map((x) => x.usdPerHour)} label="Spend per hour, last three minutes" tone="warn" />
            </Stat>
          </View>

          <View class="flex-row flex-wrap gap-3">
            <Stat label="Cache hit ratio" value={pct(hitRate())} note={`${num(gatewayStatus()?.cache.entries ?? 0)} entries`} />
            <Stat label="Rejected at admission" value={num(t()?.rejected ?? 0)} note={`${num(t()?.queueTimeouts ?? 0)} queue timeouts`} />
            <Stat label="Degraded" value={num(t()?.degraded ?? 0)} note="moved to a cheaper alias" />
            <Stat label="MCP · A2A calls" value={`${num(t()?.mcpCalls ?? 0)} · ${num(t()?.a2aRequests ?? 0)}`} />
            <If when={gatewayStatus()?.cluster}>
              {(c) => (
                <Stat label="Cluster" value={c().connected ? "In sync" : "Disconnected"} tone={c().connected ? undefined : "bad"} note={`${c().errors} sync errors`} />
              )}
            </If>
          </View>

          <Panel title="Models" meta={`${pools().length} pools`} flush actions={<Button label="Open" size="sm" variant="ghost" onPress={() => goTo("models")} />}>
            <If when={pools().length > 0} else={<Empty icon="layers" title="No models configured" />}>
              <DataGrid label="Model pools" columns={POOL_COLUMNS}>
                <Each of={pools()} key={(p) => p[0]}>
                  {(p) => {
                    const healthy = () => p()[1].targets.filter((x) => x.healthy).length;
                    const m = () => metricTotals()?.byModel[p()[0]];
                    return (
                      <Row>
                        <Cell width="grow">
                          <View class="flex-row items-center gap-2">
                            <Dot tone={healthy() === 0 ? "bad" : healthy() < p()[1].targets.length ? "warn" : "ok"} label={`${healthy()} of ${p()[1].targets.length} targets healthy`} />
                            <Text class="text-xs font-medium text-foreground font-mono truncate">{p()[0]}</Text>
                          </View>
                        </Cell>
                        <Cell width="md" muted text={p()[1].strategy} />
                        <Cell width="sm" numeric text={`${healthy()}/${p()[1].targets.length}`} />
                        <Cell width="sm" numeric text={p()[1].limit != null ? `${p()[1].inflight ?? 0}/${p()[1].limit}` : "—"} />
                        <Cell width="sm" numeric text={String(queued(p()[1].queued))} />
                        <Cell width="sm" numeric text={num(m()?.requests ?? 0)} />
                        <Cell width="sm" numeric text={num(m()?.errors ?? 0)} />
                      </Row>
                    );
                  }}
                </Each>
              </DataGrid>
            </If>
          </Panel>

          <Panel title="Busiest apps" meta="since the gateway started" flush>
            <If when={apps().length > 0} else={<Empty icon="users" title="No traffic yet" detail="Apps show here once they send requests." />}>
              <DataGrid label="Busiest apps" columns={APP_COLUMNS}>
                <Each of={apps()} key={(a) => a[0]}>
                  {(a) => {
                    const share = () => left(gatewayStatus()?.apps[a()[0]]?.tokens_available, appLimit(a()[0])?.tokens_per_min);
                    return (
                      <Row>
                        <Cell width="grow" mono text={a()[0]} />
                        <Cell width="sm" numeric text={num(a()[1].requests)} />
                        <Cell width="sm" numeric text={num(a()[1].errors)} />
                        <Cell width="sm" numeric text={num(a()[1].tokens)} />
                        <Cell width="sm" numeric text={usd(a()[1].usd)} />
                        <Cell width="lg">
                          <If when={share() != null} else={<Text class="text-xs text-muted-foreground">no limit</Text>}>
                            <Meter value={1 - share()!} label={`Tokens per minute used by ${a()[0]}`} caption={pct(share(), 0)} />
                          </If>
                        </Cell>
                      </Row>
                    );
                  }}
                </Each>
              </DataGrid>
            </If>
          </Panel>
        </View>
      </Scroll>
    </Page>
  );
}
