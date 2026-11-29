// Connect: pick a saved gateway or add one with its address and an admin key.
import { platform, signal, Text, View, Scroll } from "nsh";
import { Badge, Button, ErrorLine, Icon, IconButton, Panel, TextField } from "../ui";
import { allProfiles, connect, connectionError, connectionPhase, defaultUrl, forget, saveAndConnect } from "../store";

export function Connect() {
  const name = signal("");
  const url = signal(defaultUrl);
  const key = signal("");
  const busy = () => connectionPhase() === "connecting";
  const submit = () => {
    if (!key().trim() || busy()) return;
    void saveAndConnect({ name: name(), url: url(), key: key() });
  };
  return (
    <Scroll class="flex-1 bg-background">
      <View class="w-full max-w-[420px] self-center gap-4 px-4 py-12">
        <View class="flex-row items-center gap-2">
          <View class="size-7 items-center justify-center rounded-(--radius) bg-primary">
            <Icon name="zap" size="md" tone="onPrimary" />
          </View>
          <View>
            <Text role="header" class="text-base font-semibold text-foreground">
              KAproxy Console
            </Text>
            <Text class="text-xs text-muted-foreground">Connect to a gateway's admin API</Text>
          </View>
        </View>

        <If when={allProfiles().length > 0}>
          <Panel title="Saved gateways" flush>
            <Each of={allProfiles()} key={(p) => p.id}>
              {(p) => (
                <View class="h-10 flex-row items-center gap-2 border-b border-border px-3">
                  <Icon name="server" size="sm" tone="muted" />
                  <View class="flex-1">
                    <Text class="text-sm text-foreground truncate">{p().name}</Text>
                    <Text class="text-[11px] text-muted-foreground font-mono truncate">{p().url || "this server"}</Text>
                  </View>
                  <Button label="Connect" size="sm" variant="outline" disabled={busy()} onPress={() => void connect(p().id)} />
                  <IconButton icon="trash" label={`Forget ${p().name}`} size="sm" onPress={() => void forget(p().id)} />
                </View>
              )}
            </Each>
          </Panel>
        </If>

        <Panel title={allProfiles().length > 0 ? "Add a gateway" : "Gateway"}>
          <View class="gap-3">
            <TextField
              label="Address"
              value={url()}
              onChange={(v) => url.set(v)}
              placeholder={platform.os === "web" ? "Leave empty for this server" : "http://127.0.0.1:8080"}
              description={platform.os === "web" ? "Empty connects to the gateway serving this page." : "The gateway's base URL, without /admin."}
              mono
            />
            <TextField
              label="Admin key"
              value={key()}
              onChange={(v) => key.set(v)}
              placeholder="One of admin.keys"
              masked
              mono
              onSubmit={submit}
            />
            <TextField label="Name" value={name()} onChange={(v) => name.set(v)} placeholder="production, staging…" onSubmit={submit} />
            <If when={connectionError()}>
              <ErrorLine message={connectionError()!} />
            </If>
            <View class="flex-row items-center justify-between">
              <Badge label="Stored on this device only" />
              <Button label={busy() ? "Connecting…" : "Connect"} variant="primary" icon="zap" busy={busy()} disabled={!key().trim()} onPress={submit} />
            </View>
          </View>
        </Panel>
      </View>
    </Scroll>
  );
}
