// MCP servers and A2A agents behind the gateway, and which apps may use each.
import { Scroll, Text, View } from "nsh";
import { Badge, Cell, DataGrid, Empty, Page, Panel, Row, type Column } from "../ui";
import { ms, num } from "../format";
import { gatewayConfig, metricTotals } from "../store";
import { RefreshAction } from "./shared";

const MCP_COLUMNS: Column[] = [
  { title: "Server", width: "md" },
  { title: "URL", width: "grow" },
  { title: "Auth", width: "md" },
  { title: "Sessions", width: "sm" },
  { title: "Timeout", width: "sm", numeric: true },
  { title: "Apps", width: "xl" },
];

const A2A_COLUMNS: Column[] = [
  { title: "Agent", width: "md" },
  { title: "URL", width: "grow" },
  { title: "Auth", width: "md" },
  { title: "Timeout", width: "sm", numeric: true },
  { title: "Apps", width: "xl" },
];

export function Gateways() {
  const cfg = () => gatewayConfig();
  const mcp = () => Object.entries(cfg()?.mcp_servers ?? {});
  const a2a = () => Object.entries(cfg()?.a2a_agents ?? {});
  const appsUsing = (kind: "mcp" | "a2a", name: string) =>
    (cfg()?.tenants ?? [])
      .flatMap((t) =>
        t.apps
          .filter((a) => {
            const list = kind === "mcp" ? a.mcp?.servers : a.a2a?.agents;
            return !!list && (list.includes("*") || list.includes(name));
          })
          .map((a) => `${t.id}/${a.id}`),
      )
      .join(", ") || "none";

  return (
    <Page
      title="MCP & A2A"
      subtitle={`${num(metricTotals()?.mcpCalls ?? 0)} tool calls · ${num(metricTotals()?.a2aRequests ?? 0)} agent requests`}
      actions={<RefreshAction />}
    >
      <Scroll class="flex-1">
        <View class="gap-3 p-4">
          <Panel title="MCP servers" meta="aggregated behind POST /mcp, tools named server__tool" flush>
            <If when={mcp().length > 0} else={<Empty icon="blocks" title="No MCP servers" detail="Add them under mcp_servers: in the config file." />}>
              <DataGrid label="MCP servers" columns={MCP_COLUMNS}>
                <Each of={mcp()} key={(m) => m[0]}>
                  {(m) => (
                    <Row>
                      <Cell width="md" mono text={m()[0]} />
                      <Cell width="grow" mono muted text={m()[1].url} />
                      <Cell width="md" muted text={m()[1].token_env ? `$${m()[1].token_env}` : m()[1].headers.length ? m()[1].headers.join(", ") : "none"} />
                      <Cell width="sm">
                        <Badge label={m()[1].isolate_sessions ? "per app" : "shared"} />
                      </Cell>
                      <Cell width="sm" numeric text={ms(m()[1].timeout_ms)} />
                      <Cell width="xl" muted text={appsUsing("mcp", m()[0])} />
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </If>
          </Panel>

          <Panel title="A2A agents" meta="behind /a2a/{agent}, task ids signed per app" flush>
            <If when={a2a().length > 0} else={<Empty icon="share-2" title="No A2A agents" detail="Add them under a2a_agents: in the config file." />}>
              <DataGrid label="A2A agents" columns={A2A_COLUMNS}>
                <Each of={a2a()} key={(a) => a[0]}>
                  {(a) => (
                    <Row>
                      <Cell width="md" mono text={a()[0]} />
                      <Cell width="grow" mono muted text={a()[1].url} />
                      <Cell width="md" muted text={a()[1].token_env ? `$${a()[1].token_env}` : "none"} />
                      <Cell width="sm" numeric text={ms(a()[1].timeout_ms)} />
                      <Cell width="xl" muted text={appsUsing("a2a", a()[0])} />
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </If>
          </Panel>
          <Text class="px-1 text-xs text-muted-foreground">Credentials show as the environment variable that holds them; values never leave the gateway.</Text>
        </View>
      </Scroll>
    </Page>
  );
}
