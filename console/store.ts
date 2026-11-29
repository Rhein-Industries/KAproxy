// The console's state: saved gateways, the live connection, and what the gateway last reported.
// Signals stay private; pages read them through the accessors and change them through the actions.
import { batch, platform, signal, Storage } from "nsh";
import { api, ApiError, type Connection, type GatewayConfig, type Info, type RuntimeKey, type Status } from "./api";
import { rates, type Rates, totals, type Totals } from "./metrics";

export type Profile = { id: string; name: string; url: string; key: string };
export type Page = "overview" | "models" | "apps" | "keys" | "gateways" | "cache" | "config";
export type Phase = "idle" | "connecting" | "live" | "stale";

const PROFILES_KEY = "console.profiles";
const ACTIVE_KEY = "console.active";
const POLL_MS = 2000;
const HISTORY = 90;

/** On the web the console is usually served by the gateway itself, at `/ui/`: its own origin. */
export const defaultUrl = platform.os === "web" ? "" : "http://127.0.0.1:8080";

const profiles = signal<Profile[]>([]);
const activeId = signal<string | null>(null);
const loaded = signal(false);
const phase = signal<Phase>("idle");
const error = signal<string | null>(null);
const page = signal<Page>("overview");

const info = signal<Info | null>(null);
const status = signal<Status | null>(null);
const config = signal<GatewayConfig | null>(null);
const runtimeKeys = signal<RuntimeKey[] | null>(null);
const latest = signal<Totals | null>(null);
const history = signal<Rates[]>([]);
const updatedAt = signal<number | null>(null);

let timer: ReturnType<typeof setInterval> | null = null;
let generation = 0;

// --- reads -----------------------------------------------------------------

export const allProfiles = () => profiles();
export const activeProfile = () => profiles().find((p) => p.id === activeId()) ?? null;
export const isLoaded = () => loaded();
export const connectionPhase = () => phase();
export const connectionError = () => error();
export const currentPage = () => page();
export const gatewayInfo = () => info();
export const gatewayStatus = () => status();
export const gatewayConfig = () => config();
export const keysList = () => runtimeKeys();
export const metricTotals = () => latest();
export const rateHistory = () => history();
export const lastUpdate = () => updatedAt();
export const currentRates = (): Rates | null => history().at(-1) ?? null;

const connection = (): Connection | null => {
  const p = activeProfile();
  return p ? { url: p.url, key: p.key } : null;
};

// --- persistence -----------------------------------------------------------

async function save() {
  await Storage.setItem(PROFILES_KEY, JSON.stringify(profiles()));
  const id = activeId();
  if (id) await Storage.setItem(ACTIVE_KEY, id);
  else await Storage.removeItem(ACTIVE_KEY);
}

/** Reads the saved gateways and reconnects to the last one used. */
export async function boot() {
  try {
    const saved = JSON.parse((await Storage.getItem(PROFILES_KEY)) ?? "[]") as Profile[];
    const last = await Storage.getItem(ACTIVE_KEY);
    profiles.set(Array.isArray(saved) ? saved : []);
    loaded.set(true);
    if (last && profiles().some((p) => p.id === last)) await connect(last);
  } catch {
    loaded.set(true);
  }
}

// --- actions ---------------------------------------------------------------

export function goTo(next: Page) {
  page.set(next);
}

/** Saves a gateway (a new one, or the one with the same id) and connects to it. */
export async function saveAndConnect(p: Omit<Profile, "id"> & { id?: string }) {
  const id = p.id ?? crypto.randomUUID();
  const profile: Profile = { id, name: p.name.trim() || p.url.trim() || "This server", url: p.url.trim(), key: p.key.trim() };
  profiles.update((list) => (list.some((x) => x.id === id) ? list.map((x) => (x.id === id ? profile : x)) : [...list, profile]));
  return connect(id);
}

export async function forget(id: string) {
  if (activeId() === id) disconnect();
  profiles.update((list) => list.filter((p) => p.id !== id));
  await save();
}

/** Connects to a saved gateway: checks the key with `/admin/info`, then polls every two seconds. */
export async function connect(id: string): Promise<boolean> {
  stop();
  const gen = ++generation;
  batch(() => {
    activeId.set(id);
    phase.set("connecting");
    error.set(null);
    info.set(null);
    status.set(null);
    config.set(null);
    runtimeKeys.set(null);
    latest.set(null);
    history.set([]);
  });
  const c = connection();
  if (!c) return false;
  try {
    const [i, cfg] = await Promise.all([api.info(c), api.config(c)]);
    if (gen !== generation) return false;
    batch(() => {
      info.set(i);
      config.set(cfg);
    });
    await save();
    await poll(gen);
    if (gen !== generation) return false;
    timer = setInterval(() => void poll(gen), POLL_MS);
    return true;
  } catch (e) {
    if (gen !== generation) return false;
    batch(() => {
      phase.set("idle");
      activeId.set(null);
      error.set(e instanceof Error ? e.message : String(e));
    });
    return false;
  }
}

export function disconnect() {
  stop();
  generation++;
  batch(() => {
    activeId.set(null);
    phase.set("idle");
    error.set(null);
    info.set(null);
    status.set(null);
    config.set(null);
    runtimeKeys.set(null);
    latest.set(null);
    history.set([]);
  });
  void Storage.removeItem(ACTIVE_KEY);
}

function stop() {
  if (timer) clearInterval(timer);
  timer = null;
}

let polling = false;

/** One round: status, metrics and runtime keys. A failure marks the data stale and keeps the last values. */
async function poll(gen: number) {
  const c = connection();
  if (!c || polling) return;
  polling = true;
  try {
    const [s, m, k] = await Promise.all([api.status(c), api.metrics(c), api.keys(c)]);
    if (gen !== generation) return;
    const next = totals(m);
    const prev = latest();
    batch(() => {
      status.set(s);
      runtimeKeys.set(k.keys);
      if (prev && next.ts > prev.ts) history.update((h) => [...h, rates(prev, next)].slice(-HISTORY));
      latest.set(next);
      updatedAt.set(Date.now());
      phase.set("live");
      error.set(null);
    });
  } catch (e) {
    if (gen !== generation) return;
    batch(() => {
      phase.set("stale");
      error.set(e instanceof ApiError || e instanceof Error ? e.message : String(e));
    });
  } finally {
    polling = false;
  }
}

/** Polls now, outside the two-second rhythm (after a change). */
export async function refresh() {
  const c = connection();
  if (!c) return;
  const gen = generation;
  try {
    const [i, cfg] = await Promise.all([api.info(c), api.config(c)]);
    if (gen !== generation) return;
    batch(() => {
      info.set(i);
      config.set(cfg);
    });
  } catch {
    // The poll below reports the failure.
  }
  await poll(gen);
}

/** Runs one admin call on the live connection; throws its error for the caller to show. */
export async function withConnection<T>(f: (c: Connection) => Promise<T>): Promise<T> {
  const c = connection();
  if (!c) throw new ApiError("Not connected", 0);
  return f(c);
}

// --- derived ---------------------------------------------------------------

/** Every app as `tenant/app`, in config order. */
export const appKeys = () => (config()?.tenants ?? []).flatMap((t) => t.apps.map((a) => `${t.id}/${a.id}`));

export const modelAliases = () => Object.keys(config()?.models ?? {});
