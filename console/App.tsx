// The console's shell: the connect screen until a gateway answers, then a sidebar and the current page.
import { keymap, mount, Text, View, windowSize } from "nsh";
import { Window } from "nsh/desktop";
import { Dot, Icon, IconButton, NavItem, Select, Toaster, type IconName } from "./ui";
import {
  activeProfile,
  boot,
  connectionPhase,
  currentPage,
  disconnect,
  gatewayInfo,
  gatewayStatus,
  goTo,
  isLoaded,
  keysList,
  type Page,
} from "./store";
import { Apps } from "./pages/Apps";
import { Cache } from "./pages/Cache";
import { Config } from "./pages/Config";
import { Connect } from "./pages/Connect";
import { Gateways } from "./pages/Gateways";
import { Keys } from "./pages/Keys";
import { Models } from "./pages/Models";
import { Overview } from "./pages/Overview";

const PAGES: { id: Page; label: string; icon: IconName; shortcut: string }[] = [
  { id: "overview", label: "Overview", icon: "activity", shortcut: "mod+1" },
  { id: "models", label: "Models", icon: "layers", shortcut: "mod+2" },
  { id: "apps", label: "Tenants & apps", icon: "users", shortcut: "mod+3" },
  { id: "keys", label: "Keys", icon: "key-round", shortcut: "mod+4" },
  { id: "gateways", label: "MCP & A2A", icon: "blocks", shortcut: "mod+5" },
  { id: "cache", label: "Cache", icon: "database", shortcut: "mod+6" },
  { id: "config", label: "Config", icon: "settings", shortcut: "mod+7" },
];

void boot();

function Current() {
  return (
    <View class="flex-1">
      {(() => {
        switch (currentPage()) {
          case "overview":
            return <Overview />;
          case "models":
            return <Models />;
          case "apps":
            return <Apps />;
          case "keys":
            return <Keys />;
          case "gateways":
            return <Gateways />;
          case "cache":
            return <Cache />;
          case "config":
            return <Config />;
        }
      })()}
    </View>
  );
}

function count(id: Page): number | null {
  switch (id) {
    case "models":
      return gatewayInfo()?.counts.models ?? null;
    case "apps":
      return gatewayInfo()?.counts.apps ?? null;
    case "keys":
      return keysList()?.length ?? null;
    case "gateways": {
      const i = gatewayInfo();
      return i ? i.counts.mcp_servers + i.counts.a2a_agents : null;
    }
    default:
      return null;
  }
}

function Sidebar() {
  const unhealthy = () =>
    Object.values(gatewayStatus()?.pools ?? {}).some((p) => p.targets.length > 0 && p.targets.every((t) => !t.healthy));
  return (
    <View class="w-52 border-r border-sidebar-border bg-sidebar">
      <View class="h-12 flex-row items-center gap-2 border-b border-sidebar-border px-3">
        <View class="size-6 items-center justify-center rounded-(--radius-sm) bg-primary">
          <Icon name="zap" size="sm" tone="onPrimary" />
        </View>
        <Text class="flex-1 text-sm font-semibold text-sidebar-foreground truncate">KAproxy</Text>
        <If when={unhealthy()}>
          <Dot tone="bad" label="A model has no healthy target" />
        </If>
      </View>
      <View role="navigation" class="flex-1 gap-0.5 p-2">
        <Each of={PAGES} key={(p) => p.id}>
          {(p) => (
            <NavItem icon={p().icon} label={p().label} selected={currentPage() === p().id} count={count(p().id)} onPress={() => goTo(p().id)} />
          )}
        </Each>
      </View>
      <ConnectionFooter />
    </View>
  );
}

function ConnectionFooter() {
  const stale = () => connectionPhase() === "stale";
  return (
    <View class="flex-row items-center gap-2 border-t border-sidebar-border px-3 py-2">
      <Dot tone={stale() ? "bad" : "ok"} label={stale() ? "Not updating" : "Connected"} />
      <View class="flex-1">
        <Text class="text-xs font-medium text-sidebar-foreground truncate">{activeProfile()?.name ?? ""}</Text>
        <If when={activeProfile()?.url}>
          <Text class="text-[11px] text-muted-foreground font-mono truncate">{activeProfile()?.url ?? ""}</Text>
        </If>
      </View>
      <IconButton icon="log-out" label="Disconnect" size="sm" onPress={disconnect} />
    </View>
  );
}

/** Narrow windows (a phone's browser): the pages in a select above the content. */
function TopBar() {
  return (
    <View class="h-12 flex-row items-center gap-2 border-b border-border bg-sidebar px-3">
      <View class="size-6 items-center justify-center rounded-(--radius-sm) bg-primary">
        <Icon name="zap" size="sm" tone="onPrimary" />
      </View>
      <View class="flex-1">
        <Select label="Page" width="full" options={PAGES.map((p) => ({ value: p.id, title: p.label }))} value={currentPage()} onChange={(v) => goTo(v as Page)} />
      </View>
      <IconButton icon="log-out" label="Disconnect" size="sm" onPress={disconnect} />
    </View>
  );
}

function Console() {
  for (const p of PAGES) keymap.bind(p.shortcut, () => goTo(p.id));
  const narrow = () => windowSize().width < 760;
  return (
    <View class="flex-1 flex-row bg-background">
      <If when={!narrow()} else={<View class="flex-1"><TopBar /><Current /></View>}>
        <Sidebar />
        <Current />
      </If>
    </View>
  );
}

function App() {
  const connected = () => activeProfile() != null && (connectionPhase() === "live" || connectionPhase() === "stale");
  return (
    <View class="flex-1 bg-background">
      <If when={isLoaded()}>
        <If when={connected()} else={<Connect />}>
          <Console />
        </If>
      </If>
      <Toaster />
    </View>
  );
}

mount(() => <Window id="main">{App}</Window>);
