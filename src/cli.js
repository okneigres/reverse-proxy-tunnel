#!/usr/bin/env node
// Entry point: `node src/cli.js server` (default) | `node src/cli.js client`. Configured via env.
import fs from "node:fs";

const env = process.env;
const bool = (v) => /^(1|true|yes|on)$/i.test(String(v || ""));
const num = (v, d) => (v != null && v !== "" && !Number.isNaN(Number(v)) ? Number(v) : d);

async function runServer() {
   const { createTunnelServer, parseKeys } = await import("./server.js");

   let keySpec = env.TUNNEL_KEYS || "";
   if (env.TUNNEL_KEYS_FILE) keySpec += "\n" + fs.readFileSync(env.TUNNEL_KEYS_FILE, "utf8");
   const keys = parseKeys(keySpec);
   if (!keys.length) console.warn("[server] WARNING: no TUNNEL_KEYS configured — no client will be able to connect");

   const staticDir = env.STATIC_DIR || "/srv/static";
   const hub = createTunnelServer({
      keys,
      staticDir: fs.existsSync(staticDir) ? staticDir : null,
      spa: bool(env.STATIC_SPA),
      wsPath: env.WS_PATH,
      responseTimeoutMs: num(env.RESPONSE_TIMEOUT_MS, 120_000),
      trustProxy: bool(env.TRUST_PROXY),
      accessLog: bool(env.ACCESS_LOG),
   });

   const port = num(env.PORT, 8080);
   await hub.listen(port, env.HOST || "0.0.0.0");
   console.log(`[server] listening on :${port}, ws path ${env.WS_PATH || "/_ws_tunnel"}, static ${fs.existsSync(staticDir) ? staticDir : "(none)"}, ${keys.length} key(s)`);
   return () => hub.close();
}

/** TUNNEL_ROUTES="/api, /hello=http://other:4000, GET /status" */
function parseRoutes(spec) {
   return String(spec || "")
      .split(/[\n,]/)
      .map((s) => s.trim())
      .filter(Boolean)
      .map((s) => {
         const eq = s.indexOf("=");
         const left = (eq === -1 ? s : s.slice(0, eq)).trim();
         const target = eq === -1 ? undefined : s.slice(eq + 1).trim();
         const parts = left.split(/\s+/);
         const [method, path] = parts.length > 1 ? [parts[0], parts[1]] : ["ALL", parts[0]];
         return { method, path, target };
      });
}

async function runClient() {
   const { connectTunnel } = await import("./client.js");
   const need = (k) => env[k] || (console.error(`[client] ${k} is required`), process.exit(2));

   const client = connectTunnel({
      url: need("TUNNEL_URL"),
      key: env.TUNNEL_KEY || (env.TUNNEL_KEY_FILE ? fs.readFileSync(env.TUNNEL_KEY_FILE, "utf8").trim() : need("TUNNEL_KEY")),
      routes: parseRoutes(need("TUNNEL_ROUTES")),
      target: env.TUNNEL_TARGET,
      preserveHost: bool(env.PRESERVE_HOST),
      requestTimeoutMs: num(env.REQUEST_TIMEOUT_MS, 120_000),
   });
   return () => client.close();
}

const mode = process.argv[2] || env.MODE || "server";
const stop = mode === "client" ? await runClient() : mode === "server" ? await runServer() : (console.error(`unknown mode "${mode}" (server|client)`), process.exit(2));

for (const sig of ["SIGINT", "SIGTERM"]) {
   process.on(sig, async () => {
      console.log(`[${mode}] ${sig}, shutting down`);
      setTimeout(() => process.exit(0), 3000).unref();
      await stop();
      process.exit(0);
   });
}
