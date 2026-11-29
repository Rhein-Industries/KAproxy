// Tenants and apps: limits, live headroom and spend per app, and one app's auth and policy beside the list.
import { Scroll, signal, Text, View, windowSize } from "nsh";
import { Badge, Cell, DataGrid, Empty, IconButton, KeyValues, Meter, Page, Panel, Row, SearchField, Separator, type Column } from "../ui";
import { left, num, pct, usd } from "../format";
import type { AppConfig, Headroom, Limits } from "../api";
import { gatewayConfig, gatewayStatus, metricTotals } from "../store";
import { RefreshAction } from "./shared";

const COLUMNS: Column[] = [
  { title: "App", width: "grow" },
  { title: "Class", width: "sm" },
  { title: "Requests", width: "sm", numeric: true },
  { title: "Spend", width: "sm", numeric: true },
  { title: "Tokens / min left", width: "lg" },
  { title: "Requests / min left", width: "lg" },
  { title: "Budget left", width: "lg" },
];

const CLASS_TONE = { interactive: "info", standard: "neutral", batch: "neutral", background: "neutral" } as const;

/** One meter for a limit, or "no limit". */
function LimitMeter(props: { available: number | null | undefined; limit: number | null | undefined; label: string; money?: boolean }) {
  const share = () => left(props.available, props.limit);
  return (
    <If when={share() != null} else={<Text class="text-xs text-muted-foreground">no limit</Text>}>
      <Meter
        value={1 - share()!}
        label={props.label}
        caption={props.money ? usd(props.available ?? 0) : num(props.available ?? 0)}
      />
    </If>
  );
}

export function Apps() {
  const query = signal("");
  const selected = signal<string | null>(null);
  const wide = () => windowSize().width >= 1100;
  const rows = () => {
    const q = query().trim().toLowerCase();
    return (gatewayConfig()?.tenants ?? []).flatMap((t) =>
      t.apps.map((a) => ({ key: `${t.id}/${a.id}`, tenant: t.id, app: a })).filter((r) => !q || r.key.toLowerCase().includes(q)),
    );
  };
  const tenants = () => gatewayConfig()?.tenants ?? [];
  const head = (key: string): Headroom | undefined => gatewayStatus()?.apps[key];
  const chosen = () => rows().find((r) => r.key === selected()) ?? null;

  return (
    <Page title="Tenants & apps" subtitle={`${tenants().length} tenants · ${rows().length} apps`} actions={<RefreshAction />}>
      <View class="flex-1 flex-row">
        <Scroll class="flex-1">
          <View class="gap-3 p-4">
            <Panel title="Tenants" flush>
              <DataGrid
                label="Tenants"
                columns={[
                  { title: "Tenant", width: "grow" },
                  { title: "Apps", width: "xs", numeric: true },
                  { title: "Tokens / min left", width: "lg" },
                  { title: "Day budget left", width: "lg" },
                  { title: "Month budget left", width: "lg" },
                ]}
              >
                <Each of={tenants()} key={(t) => t.id}>
                  {(t) => (
                    <Row>
                      <Cell width="grow" mono text={t().id} />
                      <Cell width="xs" numeric text={String(t().apps.length)} />
                      <Cell width="lg">
                        <LimitMeter available={gatewayStatus()?.tenants[t().id]?.tokens_available} limit={t().limits.tokens_per_min} label={`Tokens per minute left for ${t().id}`} />
                      </Cell>
                      <Cell width="lg">
                        <LimitMeter available={gatewayStatus()?.tenants[t().id]?.usd_available} limit={t().limits.usd_per_day} label={`Daily budget left for ${t().id}`} money />
                      </Cell>
                      <Cell width="lg">
                        <LimitMeter available={gatewayStatus()?.tenants[t().id]?.usd_available} limit={t().limits.usd_per_month} label={`Monthly budget left for ${t().id}`} money />
                      </Cell>
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </Panel>

            <Panel title="Apps" flush actions={<SearchField value={query()} onChange={(v) => query.set(v)} placeholder="Filter apps" />}>
              <If when={rows().length > 0} else={<Empty icon="users" title={query() ? "No app matches" : "No apps configured"} />}>
                <DataGrid label="Apps" columns={COLUMNS}>
                  <Each of={rows()} key={(r) => r.key}>
                    {(r) => {
                      const m = () => metricTotals()?.byApp[r().key];
                      return (
                        <Row testID={`app:${r().key}`}>
                          <Cell width="grow">
                            <View class="flex-row items-center gap-1">
                              <IconButton
                                icon="chevron-right"
                                label={`Show ${r().key}`}
                                size="sm"
                                selected={selected() === r().key}
                                onPress={() => selected.set(selected() === r().key ? null : r().key)}
                              />
                              <Text class="text-xs font-mono text-foreground truncate">{r().key}</Text>
                            </View>
                          </Cell>
                          <Cell width="sm">
                            <Badge label={r().app.class} tone={CLASS_TONE[r().app.class]} />
                          </Cell>
                          <Cell width="sm" numeric text={num(m()?.requests ?? 0)} />
                          <Cell width="sm" numeric text={usd(m()?.usd ?? 0)} />
                          <Cell width="lg">
                            <LimitMeter available={head(r().key)?.tokens_available} limit={r().app.limits.tokens_per_min} label={`Tokens per minute left for ${r().key}`} />
                          </Cell>
                          <Cell width="lg">
                            <LimitMeter available={head(r().key)?.requests_available} limit={r().app.limits.requests_per_min} label={`Requests per minute left for ${r().key}`} />
                          </Cell>
                          <Cell width="lg">
                            <LimitMeter available={head(r().key)?.usd_available} limit={r().app.limits.usd_per_day ?? r().app.limits.usd_per_month} label={`Budget left for ${r().key}`} money />
                          </Cell>
                        </Row>
                      );
                    }}
                  </Each>
                </DataGrid>
              </If>
            </Panel>

            <If when={wide() ? null : chosen()}>
              {(c) => <AppDetail appKey={c().key} app={c().app} onClose={() => selected.set(null)} />}
            </If>
          </View>
        </Scroll>
        <If when={wide() ? chosen() : null}>
          {(c) => (
            <View class="w-96 border-l border-border bg-card">
              <Scroll class="flex-1">
                <View class="p-3">
                  <AppDetail appKey={c().key} app={c().app} onClose={() => selected.set(null)} />
                </View>
              </Scroll>
            </View>
          )}
        </If>
      </View>
    </Page>
  );
}

const limitRows = (l: Limits): [string, string][] => [
  ["Tokens / min", l.tokens_per_min != null ? num(l.tokens_per_min) : "—"],
  ["Requests / min", l.requests_per_min != null ? num(l.requests_per_min) : "—"],
  ["Concurrency", l.max_concurrency != null ? String(l.max_concurrency) : "—"],
  ["$ / day", l.usd_per_day != null ? usd(l.usd_per_day) : "—"],
  ["$ / month", l.usd_per_month != null ? usd(l.usd_per_month) : "—"],
];

function AppDetail(props: { appKey: string; app: AppConfig; onClose: () => void }) {
  const m = () => metricTotals()?.byApp[props.appKey];
  return (
    <View class="gap-3">
      <View class="flex-row items-center gap-2">
        <Text role="header" class="flex-1 text-sm font-semibold font-mono text-foreground truncate">
          {props.appKey}
        </Text>
        <IconButton icon="x" label="Close details" size="sm" onPress={props.onClose} />
      </View>
      <KeyValues
        rows={[
          ["Class", props.app.class],
          ["Models", props.app.allow_models.length ? props.app.allow_models.join(", ") : "all"],
          ["Requests", num(m()?.requests ?? 0)],
          ["Error rate", pct(m() && m()!.requests > 0 ? m()!.errors / m()!.requests : 0)],
          ["Tokens", num(m()?.tokens ?? 0)],
          ["Spend", usd(m()?.usd ?? 0)],
        ]}
      />
      <Separator />
      <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Limits</Text>
      <KeyValues rows={limitRows(props.app.limits)} />
      <If when={props.app.end_user_limits}>
        <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Per end user</Text>
        <KeyValues rows={limitRows(props.app.end_user_limits!)} />
      </If>
      <Separator />
      <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Credentials</Text>
      <View class="flex-row flex-wrap gap-1.5">
        <Each of={props.app.keys} key={(k) => k.id}>
          {(k) => <Badge label={`key ${k().id}${k().disabled ? " (disabled)" : ""}`} tone={k().disabled ? "warn" : "neutral"} mono />}
        </Each>
        <Each of={props.app.auth}>
          {(a) => <Badge label={a().type === "jwt" ? `jwt ${(a() as { issuer: string }).issuer}` : "mTLS"} tone="info" />}
        </Each>
        <If when={props.app.keys.length === 0 && props.app.auth.length === 0}>
          <Text class="text-xs text-muted-foreground">Only runtime keys.</Text>
        </If>
      </View>
      <Separator />
      <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">Policy</Text>
      <KeyValues
        rows={[
          ["Max tokens", props.app.policy.max_tokens],
          ["Max request", props.app.policy.max_request_bytes != null ? `${num(props.app.policy.max_request_bytes)} B` : null],
          ["Stream", props.app.policy.stream == null ? "either" : props.app.policy.stream ? "required" : "refused"],
          ["Allowed tools", props.app.policy.allow_tools.join(", ") || "any"],
          ["Denied tools", props.app.policy.deny_tools.join(", ")],
        ]}
      />
      <Each of={props.app.policy.rules}>
        {(r) => (
          <View class="gap-0.5 rounded-(--radius) bg-muted px-2 py-1.5">
            <Text class="text-[11px] font-mono text-foreground select-text">{r().expr}</Text>
            <If when={r().message}>
              <Text class="text-[11px] text-muted-foreground">{r().message}</Text>
            </If>
          </View>
        )}
      </Each>
      <If when={props.app.mcp}>
        {(mcp) => (
          <View class="gap-3">
            <Separator />
            <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">MCP</Text>
            <KeyValues
              rows={[
                ["Servers", mcp().servers.join(", ")],
                ["Allowed tools", mcp().allow_tools.join(", ") || "all"],
                ["Denied tools", mcp().deny_tools.join(", ")],
                ["Calls / min", mcp().calls_per_min],
              ]}
            />
          </View>
        )}
      </If>
      <If when={props.app.a2a}>
        {(a2a) => (
          <View class="gap-3">
            <Separator />
            <Text class="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">A2A</Text>
            <KeyValues
              rows={[
                ["Agents", a2a().agents.join(", ")],
                ["Allowed skills", a2a().allow_skills.join(", ") || "all"],
                ["Denied skills", a2a().deny_skills.join(", ")],
                ["Calls / min", a2a().calls_per_min],
                ["Push notifications", a2a().allow_push_notifications],
              ]}
            />
          </View>
        )}
      </If>
    </View>
  );
}
