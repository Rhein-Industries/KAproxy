// Keys: runtime keys (create, show once, revoke) and the keys in the config file (revoke).
import { Clipboard, Scroll, signal, Text, View } from "nsh";
import { Badge, Button, Cell, DataGrid, Empty, ErrorLine, IconButton, Modal, Page, Panel, Row, SearchField, Select, TextField, toast, type Column } from "../ui";
import { when } from "../format";
import { api } from "../api";
import { appKeys, gatewayConfig, keysList, modelAliases, refresh, withConnection } from "../store";
import { confirmAndRun, RefreshAction } from "./shared";

const RUNTIME_COLUMNS: Column[] = [
  { title: "Key", width: "lg" },
  { title: "App", width: "grow" },
  { title: "Models", width: "lg" },
  { title: "Created", width: "md" },
  { title: "Expires", width: "md" },
  { title: "", width: "xs" },
];

const CONFIG_COLUMNS: Column[] = [
  { title: "Key", width: "lg" },
  { title: "App", width: "grow" },
  { title: "Source", width: "sm" },
  { title: "Models", width: "lg" },
  { title: "Expires", width: "md" },
  { title: "", width: "xs" },
];

const EXPIRY = [
  { value: "never", title: "Never" },
  { value: "3600", title: "1 hour" },
  { value: "86400", title: "1 day" },
  { value: "604800", title: "7 days" },
  { value: "2592000", title: "30 days" },
  { value: "7776000", title: "90 days" },
];

export function Keys() {
  const query = signal("");
  const creating = signal(false);
  const match = (s: string) => !query().trim() || s.toLowerCase().includes(query().trim().toLowerCase());
  const runtime = () => (keysList() ?? []).filter((k) => match(`${k.app} ${k.id}`));
  const fromConfig = () =>
    (gatewayConfig()?.tenants ?? []).flatMap((t) =>
      t.apps.flatMap((a) => a.keys.map((k) => ({ ...k, app: `${t.id}/${a.id}` }))).filter((k) => match(`${k.app} ${k.id}`)),
    );
  const revoke = (id: string, label: string) =>
    confirmAndRun({
      title: `Revoke ${label}?`,
      message: "Requests with this key fail from now on, on every instance. The revocation is kept across reloads.",
      confirm: "Revoke",
      destructive: true,
      run: () => withConnection((c) => api.revokeKey(c, id)),
      done: `Revoked ${label}`,
    });

  return (
    <Page
      title="Keys"
      subtitle="Virtual keys apps call the gateway with"
      actions={
        <View class="flex-row items-center gap-2">
          <SearchField value={query()} onChange={(v) => query.set(v)} placeholder="Filter keys" />
          <Button label="New key" icon="plus" variant="primary" size="sm" onPress={() => creating.set(true)} />
          <RefreshAction />
        </View>
      }
    >
      <Scroll class="flex-1">
        <View class="gap-3 p-4">
          <Panel title="Runtime keys" meta="created through the admin API; hashes persist to admin.key_store" flush>
            <If
              when={runtime().length > 0}
              else={
                <Empty
                  icon="key-round"
                  title={query() ? "No key matches" : "No runtime keys"}
                  detail="Keys created here work at once on every instance, and only their hash is stored."
                  action={<Button label="New key" icon="plus" size="sm" onPress={() => creating.set(true)} />}
                />
              }
            >
              <DataGrid label="Runtime keys" columns={RUNTIME_COLUMNS}>
                <Each of={runtime()} key={(k) => `${k.app}/${k.id}`}>
                  {(k) => (
                    <Row testID={`key:${k().id}`}>
                      <Cell width="lg" mono text={k().id} />
                      <Cell width="grow" mono muted text={k().app} />
                      <Cell width="lg" muted text={k().allow_models.length ? k().allow_models.join(", ") : "app's models"} />
                      <Cell width="md" muted text={when(k().created_at)} />
                      <Cell width="md">
                        <If when={k().expires_at} else={<Text class="text-xs text-muted-foreground">never</Text>}>
                          <Badge label={when(k().expires_at)} tone={k().expires_at! * 1000 < Date.now() ? "bad" : "neutral"} />
                        </If>
                      </Cell>
                      <Cell width="xs" numeric>
                        <IconButton icon="trash" label={`Revoke ${k().id}`} size="sm" onPress={() => void revoke(k().id, k().id)} />
                      </Cell>
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </If>
          </Panel>

          <Panel title="Config keys" meta="from the config file; revoking one keeps it revoked across reloads" flush>
            <If when={fromConfig().length > 0} else={<Empty icon="lock" title={query() ? "No key matches" : "No keys in the config"} />}>
              <DataGrid label="Keys from the config file" columns={CONFIG_COLUMNS}>
                <Each of={fromConfig()} key={(k) => `${k.app}/${k.id}`}>
                  {(k) => (
                    <Row>
                      <Cell width="lg" mono text={k().id} />
                      <Cell width="grow" mono muted text={k().app} />
                      <Cell width="sm">
                        <Badge label={k().source} tone={k().source === "plaintext" ? "warn" : "neutral"} />
                      </Cell>
                      <Cell width="lg" muted text={k().allow_models.length ? k().allow_models.join(", ") : "app's models"} />
                      <Cell width="md" muted text={k().expires_at ?? "never"} />
                      <Cell width="xs" numeric>
                        <IconButton
                          icon="trash"
                          label={`Revoke ${k().app}/${k().id}`}
                          size="sm"
                          onPress={() => void revoke(`${k().app}/${k().id}`, `${k().app}/${k().id}`)}
                        />
                      </Cell>
                    </Row>
                  )}
                </Each>
              </DataGrid>
            </If>
          </Panel>
        </View>
      </Scroll>
      <CreateKey open={creating()} onClose={() => creating.set(false)} />
    </Page>
  );
}

/** The new key dialog; after creation it shows the secret once, with a copy button. */
function CreateKey(props: { open: boolean; onClose: () => void }) {
  const app = signal<string | null>(null);
  const id = signal("");
  const expiry = signal("never");
  const models = signal<string[]>([]);
  const busy = signal(false);
  const failure = signal<string | null>(null);
  const created = signal<{ id: string; app: string; key: string } | null>(null);

  const close = () => {
    app.set(null);
    id.set("");
    expiry.set("never");
    models.set([]);
    failure.set(null);
    created.set(null);
    props.onClose();
  };
  const toggleModel = (m: string) => models.update((list) => (list.includes(m) ? list.filter((x) => x !== m) : [...list, m]));
  const submit = async () => {
    const target = app();
    if (!target || busy()) return;
    const [tenant, appId] = target.split("/");
    busy.set(true);
    failure.set(null);
    try {
      const res = await withConnection((c) =>
        api.createKey(c, {
          tenant,
          app: appId,
          id: id().trim() || undefined,
          expires_in_secs: expiry() === "never" ? undefined : Number(expiry()),
          allow_models: models(),
        }),
      );
      created.set({ id: res.id, app: res.app, key: res.key });
      void refresh();
    } catch (e) {
      failure.set(e instanceof Error ? e.message : String(e));
    } finally {
      busy.set(false);
    }
  };
  const copy = async () => {
    const c = created();
    if (!c) return;
    const result = await Clipboard.writeText(c.key);
    if (result === "failed") toast("Could not copy: select the key and copy it by hand", "bad");
    else if (result === "written") toast("Key copied");
  };

  return (
    <Modal
      open={props.open}
      onClose={close}
      title={created() ? "Key created" : "New runtime key"}
      description={created() ? "Copy it now: the gateway keeps only its hash and cannot show it again." : "The key works at once on every instance of the gateway."}
      footer={
        <If
          when={created()}
          else={
            <View class="flex-row gap-2">
              <Button label="Cancel" variant="ghost" onPress={close} />
              <Button label="Create key" variant="primary" busy={busy()} disabled={!app()} onPress={() => void submit()} />
            </View>
          }
        >
          <Button label="Done" variant="primary" onPress={close} />
        </If>
      }
    >
      <If
        when={created()}
        else={
          <View class="gap-3">
            <View class="gap-1">
              <Text class="text-xs font-medium text-foreground">App</Text>
              <Select
                label="App"
                width="full"
                placeholder="Choose an app"
                options={appKeys().map((k) => ({ value: k, title: k }))}
                value={app()}
                onChange={(v) => app.set(v)}
              />
            </View>
            <TextField label="Key id" value={id()} onChange={(v) => id.set(v)} placeholder="ci, laptop-anna… (optional)" mono />
            <View class="gap-1">
              <Text class="text-xs font-medium text-foreground">Expires</Text>
              <Select label="Expires" width="md" options={EXPIRY} value={expiry()} onChange={(v) => expiry.set(v)} />
            </View>
            <View class="gap-1">
              <Text class="text-xs font-medium text-foreground">Models</Text>
              <Text class="text-xs text-muted-foreground">None chosen: the app's own allow list.</Text>
              <View class="flex-row flex-wrap gap-1.5">
                <Each of={modelAliases()}>
                  {(m) => (
                    <Button
                      label={m()}
                      size="sm"
                      variant={models().includes(m()) ? "primary" : "outline"}
                      icon={models().includes(m()) ? "check" : undefined}
                      onPress={() => toggleModel(m())}
                    />
                  )}
                </Each>
              </View>
            </View>
            <If when={failure()}>
              <ErrorLine message={failure()!} />
            </If>
          </View>
        }
      >
        {(c) => (
          <View class="gap-2">
            <Text class="text-xs text-muted-foreground">
              {c().id} for {c().app}
            </Text>
            <View class="flex-row items-center gap-2 rounded-(--radius) border border-border bg-muted px-2.5 py-2">
              <Text testID="new-key" class="flex-1 text-xs font-mono text-foreground select-text">
                {c().key}
              </Text>
              <IconButton icon="copy" label="Copy key" size="sm" onPress={() => void copy()} />
            </View>
          </View>
        )}
      </If>
    </Modal>
  );
}
