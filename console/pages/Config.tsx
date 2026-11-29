// Config: the running gateway, providers, QoS classes and the redacted config; reload from the file.
import { Scroll, signal, Text, View } from "nsh";
import { Badge, Button, Cell, DataGrid, KeyValues, Page, Panel, Row, Segmented, type Column } from "../ui";
import { ms } from "../format";
import { api } from "../api";
import { gatewayConfig, gatewayInfo, withConnection } from "../store";
import { confirmAndRun, RefreshAction } from "./shared";

const PROVIDER_COLUMNS: Column[] = [
  { title: "Provider", width: "md" },
  { title: "Kind", width: "md" },
  { title: "Endpoint", width: "grow" },
  { title: "Credentials", width: "lg" },
  { title: "TTFT limit", width: "sm", numeric: true },
  { title: "Total limit", width: "sm", numeric: true },
];

const CLASS_COLUMNS: Column[] = [
  { title: "Class", width: "grow" },
  { title: "Weight", width: "sm", numeric: true },
  { title: "Max queue", width: "md", numeric: true },
];

export function Config() {
  const view = signal("summary");
  const info = () => gatewayInfo();
  const cfg = () => gatewayConfig();
  const reload = () =>
    confirmAndRun({
      title: "Reload the config file?",
      message: `The gateway reads ${info()?.config_path ?? "its config file"} again and swaps it in. In-flight requests keep the old config; a file that does not validate is refused and the running config stays.`,
      confirm: "Reload",
      run: () => withConnection((c) => api.reload(c)),
      done: "Config reloaded",
    });

  return (
    <Page
      title="Config"
      subtitle={info()?.config_path ?? undefined}
      actions={
        <View class="flex-row items-center gap-2">
          <Segmented
            label="View"
            value={view()}
            onChange={(v) => view.set(v)}
            options={[
              { value: "summary", title: "Summary" },
              { value: "json", title: "JSON" },
            ]}
          />
          <Button label="Reload config" icon="refresh-cw" size="sm" variant="outline" onPress={() => void reload()} />
          <RefreshAction />
        </View>
      }
    >
      <Scroll class="flex-1">
        <If
          when={view() === "summary"}
          else={
            <View class="p-4">
              <Panel title="Running config" meta="secrets are left out by the gateway">
                <Text class="text-[11px] font-mono text-foreground select-text">{JSON.stringify(cfg(), null, 2)}</Text>
              </Panel>
            </View>
          }
        >
          <View class="gap-3 p-4">
            <View class="flex-row flex-wrap gap-3">
              <Panel title="Gateway" class="min-w-80 flex-1">
                <KeyValues
                  rows={[
                    ["Version", info()?.version],
                    ["Listen", info()?.listen],
                    ["Config file", info()?.config_path],
                    ["TLS", info()?.tls ? (cfg()?.tls?.client_ca ? "on, client certificates accepted" : "on") : "off"],
                    ["Cluster", cfg()?.cluster ? `Redis${cfg()!.cluster!.redis_url_env ? ` ($${cfg()!.cluster!.redis_url_env})` : ""}, sync ${cfg()!.cluster!.sync_interval_ms} ms` : "single instance"],
                    ["Tracing", cfg()?.telemetry ? `${cfg()!.telemetry!.otlp_endpoint ?? "OTEL_EXPORTER_OTLP_ENDPOINT"}, ${cfg()!.telemetry!.sample_ratio * 100}% sampled` : "off"],
                  ]}
                />
              </Panel>
              <Panel title="Admin" class="min-w-80 flex-1">
                <KeyValues
                  rows={[
                    ["Admin keys", cfg()?.admin.keys.map((k) => k.id).join(", ")],
                    ["Key store", cfg()?.admin.key_store ?? "memory only"],
                    ["CORS origins", cfg()?.admin.cors_origins.join(", ") || "none"],
                    ["Web console", cfg()?.admin.ui_dir ? `/ui/ from ${cfg()!.admin.ui_dir}` : "not served"],
                  ]}
                />
              </Panel>
            </View>

            <Panel title="Providers" flush>
              <DataGrid label="Providers" columns={PROVIDER_COLUMNS}>
                <Each of={Object.entries(cfg()?.providers ?? {})} key={(p) => p[0]}>
                  {(p) => (
                    <Row>
                      <Cell width="md" mono text={p()[0]} />
                      <Cell width="md">
                        <Badge label={p()[1].kind} />
                      </Cell>
                      <Cell width="grow" mono muted text={p()[1].base_url ?? ([p()[1].region, p()[1].project, p()[1].location].filter(Boolean).join(" · ") || "default")} />
                      <Cell width="lg" muted text={p()[1].api_key_env ? `$${p()[1].api_key_env}` : p()[1].api_key ? "key in config" : ["bedrock", "vertex", "vertex_anthropic"].includes(p()[1].kind) ? "ambient (cloud credentials)" : "none"} />
                      <Cell width="sm" numeric text={ms(p()[1].timeouts.ttft_ms)} />
                      <Cell width="sm" numeric text={ms(p()[1].timeouts.request_ms)} />
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </Panel>

            <Panel title="QoS classes" meta="weighted fair queuing between classes" flush>
              <DataGrid label="QoS classes" columns={CLASS_COLUMNS}>
                <Each of={Object.entries(cfg()?.qos.classes ?? {})} key={(c) => c[0]}>
                  {(c) => (
                    <Row>
                      <Cell width="grow" text={c()[0]} />
                      <Cell width="sm" numeric text={String(c()[1].weight)} />
                      <Cell width="md" numeric text={ms(c()[1].max_queue_ms)} />
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </Panel>
          </View>
        </If>
      </Scroll>
    </Page>
  );
}
