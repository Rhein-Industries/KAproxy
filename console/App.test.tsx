// The console's flows, with the steps an operator takes, against a stubbed gateway.
import { expect, open, test } from "nsh/test";
import { GW, routes } from "./tests/fixtures";

const desktop = { platform: "macos" as const, width: 1280, height: 800 };

async function connected(network = routes()) {
  const app = await open("./App.tsx", { ...desktop, network });
  await app.type("text:One of admin.keys", "admin-key");
  await app.press("role:button[Connect]");
  await app.waitFor("Busiest apps");
  return app;
}

test("connects with an admin key and shows the overview", async () => {
  const app = await connected();
  expect(app.shows("chat-default")).toBe(true);
  expect(app.shows("acme/support-bot")).toBe(true);
  const sent = app.requests().find((r) => r.url === `${GW}/admin/info`);
  expect(sent?.headers.authorization).toBe("Bearer admin-key");
  // The gateway is saved for next time.
  await app.waitUntil(() => (app.storage()["console.profiles"] ?? "").includes(GW));
});

test("a refused key stays on the connect screen with the reason", async () => {
  const app = await open("./App.tsx", {
    ...desktop,
    network: routes({ [`GET ${GW}/admin/info`]: { status: 401, body: { error: { message: "admin key required" } } } }),
  });
  await app.type("text:One of admin.keys", "wrong");
  await app.press("role:button[Connect]");
  await app.waitFor("The admin key was refused.");
  expect(app.shows("Busiest apps")).toBe(false);
});

test("models show each target's health", async () => {
  const app = await connected();
  await app.press("role:button[Models]");
  await app.waitFor("anthropic/claude-sonnet");
  expect(app.shows("openai/gpt-4o")).toBe(true);
  expect(app.shows("label:Circuit open")).toBe(true);
});

test("a new key is shown once, then the dialog closes", async () => {
  const app = await connected(
    routes({
      [`POST ${GW}/admin/keys`]: (req: { body?: string }) => ({
        status: 201,
        body: { id: JSON.parse(req.body!).id ?? "rt-1", app: "acme/support-bot", key: "kap_secret_123", expires_at: null },
      }),
    }),
  );
  await app.press("role:button[Keys]");
  await app.waitFor("No runtime keys");
  await app.press("role:button[New key] >> nth=0");
  await app.waitFor("New runtime key");
  await app.press("label:App");
  await app.press("text:acme/support-bot >> nth=0");
  await app.type("text:ci, laptop-anna… (optional)", "ci");
  await app.press("role:button[Create key]");
  await app.waitFor("id:new-key");
  expect(app.shows("kap_secret_123")).toBe(true);
  const post = app.requests().find((r) => r.method === "POST");
  expect(JSON.parse(post!.body!)).toEqual({ tenant: "acme", app: "support-bot", id: "ci", allow_models: [] });
  await app.press("role:button[Done]");
  await app.waitFor("kap_secret_123", { state: "gone" });
});

test("disconnecting goes back to the saved gateways", async () => {
  const app = await connected();
  await app.press("label:Disconnect");
  await app.waitFor("Connect to a gateway's admin API");
  expect(app.shows("SAVED GATEWAYS")).toBe(true);
});

test("every page opens without errors", async () => {
  const app = await connected();
  for (const [page, shows] of [
    ["Tenants & apps", "acme/support-bot"],
    ["MCP & A2A", "text:https://mcp.github.test/mcp"],
    ["Cache", "12"],
    ["Config", "0.0.0.0:8080"],
  ] as const) {
    await app.press(`role:button[${page}]`);
    await app.waitFor(shows);
  }
});

test("a narrow window swaps the sidebar for a page picker", async () => {
  const app = await open("./App.tsx", { platform: "web", width: 420, height: 800, network: routes() });
  await app.type("text:Leave empty for this server", GW);
  await app.type("text:One of admin.keys", "admin-key");
  await app.press("role:button[Connect]");
  await app.waitFor("Busiest apps");
  expect(app.shows("label:Page")).toBe(true);
});
