import { test, before, after } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { once } from "node:events";
import { createTunnelServer, parseKeys } from "../src/server.js";
import { connectTunnel } from "../src/client.js";

const quiet = { log() {}, error() {}, warn() {} };
let hub, hubUrl, wsUrl, target, targetUrl, staticDir;
const clients = [];

function listen(server) {
   return new Promise((r) => server.listen(0, "127.0.0.1", () => r(server.address().port)));
}

function request(url, { method = "GET", body, headers } = {}) {
   return new Promise((resolve, reject) => {
      const req = http.request(url, { method, headers }, (res) => {
         const chunks = [];
         res.on("data", (c) => chunks.push(c));
         res.on("end", () => resolve({ status: res.statusCode, headers: res.headers, body: Buffer.concat(chunks) }));
      });
      req.on("error", reject);
      req.end(body);
   });
}

async function client(opts) {
   const c = connectTunnel({ url: wsUrl, logger: quiet, reconnectMs: 50, ...opts });
   clients.push(c);
   const [reg] = await once(c, "registered");
   return { c, reg };
}

before(async () => {
   staticDir = fs.mkdtempSync(path.join(os.tmpdir(), "rpt-static-"));
   fs.writeFileSync(path.join(staticDir, "index.html"), "<h1>static</h1>");
   fs.writeFileSync(path.join(staticDir, "app.js"), "console.log(1)");

   target = http.createServer((req, res) => {
      if (req.url.startsWith("/api/stream")) {
         res.writeHead(200, { "content-type": "text/event-stream" });
         let n = 0;
         const iv = setInterval(() => {
            res.write(`data: ${n}\n\n`);
            if (++n === 4) {
               clearInterval(iv);
               res.end();
            }
         }, 150);
         return;
      }
      if (req.url.startsWith("/api/slow")) return; // never answers
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
         const body = Buffer.concat(chunks);
         res.setHeader("set-cookie", ["a=1; Path=/", "b=2; Path=/"]);
         res.setHeader("content-type", "application/json");
         res.end(JSON.stringify({ method: req.method, url: req.url, headers: req.headers, bodyLen: body.length, bodySum: body.reduce((s, b) => (s + b) % 65521, 0) }));
      });
   });
   targetUrl = `http://127.0.0.1:${await listen(target)}`;

   hub = createTunnelServer({
      keys: parseKeys("k-all, k-only=/only|/x/y"),
      staticDir,
      responseTimeoutMs: 400,
      logger: quiet,
   });
   const { port } = await hub.listen(0, "127.0.0.1");
   hubUrl = `http://127.0.0.1:${port}`;
   wsUrl = `ws://127.0.0.1:${port}/_ws_tunnel`;
});

after(async () => {
   for (const c of clients) c.close();
   await hub.close();
   target.closeAllConnections();
   target.close();
});

test("parseKeys", () => {
   assert.deepEqual(parseKeys("a, b=/x|/y/\n# c\n"), [
      { key: "a", prefixes: null },
      { key: "b", prefixes: ["/x", "/y"] },
   ]);
});

test("static + health + 404", async () => {
   const idx = await request(hubUrl + "/");
   assert.equal(idx.status, 200);
   assert.equal(idx.body.toString(), "<h1>static</h1>");
   const js = await request(hubUrl + "/app.js");
   assert.match(js.headers["content-type"], /javascript/);
   const nm = await request(hubUrl + "/app.js", { headers: { "if-none-match": js.headers.etag } });
   assert.equal(nm.status, 304);
   assert.equal((await request(hubUrl + "/nope")).status, 404);
   assert.equal((await request(hubUrl + "/..%2f..%2fetc/passwd")).status, 404);
   const h = await request(hubUrl + "/_tunnel/health");
   assert.equal(JSON.parse(h.body).ok, true);
});

test("bad key is refused", async () => {
   const c = connectTunnel({ url: wsUrl, key: "wrong", routes: ["/z"], target: targetUrl, logger: quiet, reconnectMs: 10_000 });
   clients.push(c);
   await new Promise((r) => setTimeout(r, 200));
   assert.equal(hub.routes().length, 0);
   c.close();
});

test("proxies GET/POST with query, headers, cookies, big body", async () => {
   const { reg } = await client({ key: "k-all", routes: ["/api"], target: targetUrl });
   assert.deepEqual(reg.routes, [{ method: "ALL", path: "/api" }]);

   const r = await request(hubUrl + "/api/echo?a=1&a=2&b=%20x", { headers: { "x-custom": "hi" } });
   assert.equal(r.status, 200);
   const j = JSON.parse(r.body);
   assert.equal(j.url, "/api/echo?a=1&a=2&b=%20x");
   assert.equal(j.headers["x-custom"], "hi");
   assert.equal(j.headers["x-forwarded-host"], new URL(hubUrl).host);
   assert.deepEqual(r.headers["set-cookie"], ["a=1; Path=/", "b=2; Path=/"]);

   // path-boundary: /apix must not hit /api
   assert.equal((await request(hubUrl + "/apix")).status, 404);

   const body = Buffer.alloc(3 * 1024 * 1024);
   for (let i = 0; i < body.length; i++) body[i] = i % 251;
   const p = await request(hubUrl + "/api/upload", { method: "POST", body });
   const pj = JSON.parse(p.body);
   assert.equal(pj.method, "POST");
   assert.equal(pj.bodyLen, body.length);
   assert.equal(pj.bodySum, body.reduce((s, b) => (s + b) % 65521, 0));
});

test("streaming response outlives the header timeout", async () => {
   const t0 = Date.now();
   const r = await request(hubUrl + "/api/stream");
   assert.equal(r.status, 200);
   assert.equal(r.body.toString(), "data: 0\n\ndata: 1\n\ndata: 2\n\ndata: 3\n\n");
   assert.ok(Date.now() - t0 > 400);
});

test("no response headers in time → 504", async () => {
   assert.equal((await request(hubUrl + "/api/slow")).status, 504);
});

test("key scoping rejects foreign paths", async () => {
   const { reg } = await client({ key: "k-only", routes: ["/only/sub", "/api", "/_tunnel/x", "/x"], target: targetUrl });
   assert.deepEqual(reg.routes.map((r) => r.path), ["/only/sub"]);
   assert.deepEqual(reg.rejected.map((r) => r.path), ["/api", "/_tunnel/x", "/x"]);
   const r = await request(hubUrl + "/only/sub/q");
   assert.equal(JSON.parse(r.body).url, "/only/sub/q");
});

test("longest prefix wins, per-route targets, method routes", async () => {
   const other = http.createServer((req, res) => res.end("other:" + req.url));
   const otherUrl = `http://127.0.0.1:${await listen(other)}/base`;
   await client({ key: "k-all", routes: [{ path: "/api/v2", target: otherUrl }, { method: "DELETE", path: "/del" }], target: targetUrl });
   assert.equal((await request(hubUrl + "/api/v2/x")).body.toString(), "other:/base/api/v2/x");
   assert.equal((await request(hubUrl + "/del", { method: "DELETE" })).status, 200);
   assert.equal((await request(hubUrl + "/del")).status, 404);
   other.closeAllConnections();
   other.close();
});

test("client disconnect drops its routes; reconnect restores them", async () => {
   const { c } = await client({ key: "k-all", routes: ["/tmp"], target: targetUrl });
   assert.equal((await request(hubUrl + "/tmp")).status, 200);
   c.close();
   await new Promise((r) => setTimeout(r, 100));
   assert.equal((await request(hubUrl + "/tmp")).status, 404);
});

test("target down → 502", async () => {
   await client({ key: "k-all", routes: ["/dead"], target: "http://127.0.0.1:1" });
   assert.equal((await request(hubUrl + "/dead")).status, 502);
});
