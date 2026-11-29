import http from "node:http";
import crypto from "node:crypto";
import { WebSocketServer } from "ws";
import {
   DEFAULT_WS_PATH,
   RESERVED_PREFIX,
   cleanHeaders,
   decodeChunk,
   encodeChunk,
   normalizePath,
   normalizeRoute,
   parseJson,
   pathMatches,
   requestPathname,
   routeKey,
} from "./protocol.js";
import { createStaticHandler } from "./static.js";

const WS_HIGH_WATER = 8 * 1024 * 1024;

/**
 * Key spec: "key" (any path) or "key=/api|/hello" (only these path prefixes).
 * Several specs are separated by commas or newlines; "#" starts a comment line.
 * @returns {Array<{ key: string, prefixes: string[] | null }>}
 */
export function parseKeys(spec) {
   const out = [];
   for (const line of String(spec || "").split(/[\n,]/)) {
      const s = line.trim();
      if (!s || s.startsWith("#")) continue;
      const eq = s.indexOf("=");
      const key = (eq === -1 ? s : s.slice(0, eq)).trim();
      const prefixes = eq === -1 ? null : s.slice(eq + 1).split("|").map((p) => p.trim()).filter(Boolean).map(normalizePath);
      if (key) out.push({ key, prefixes: prefixes && prefixes.length ? prefixes : null });
   }
   return out;
}

const sha = (s) => crypto.createHash("sha256").update(String(s)).digest();

function extractKey(req) {
   const auth = req.headers.authorization;
   if (typeof auth === "string" && /^bearer\s+/i.test(auth)) return auth.replace(/^bearer\s+/i, "").trim();
   if (typeof req.headers["x-tunnel-key"] === "string") return req.headers["x-tunnel-key"];
   try {
      return new URL(req.url, "http://x").searchParams.get("key");
   } catch {
      return null;
   }
}

/**
 * @param {object} opts
 * @param {Array<{key:string,prefixes:string[]|null}>} opts.keys
 * @param {string} [opts.staticDir]
 * @param {boolean} [opts.spa]          serve index.html for unknown extension-less paths
 * @param {string} [opts.wsPath]
 * @param {number} [opts.responseTimeoutMs]  max wait for response headers from a tunnel client
 * @param {number} [opts.pingIntervalMs]
 * @param {boolean} [opts.trustProxy]   append to incoming X-Forwarded-* instead of overwriting
 * @param {boolean} [opts.accessLog]
 * @param {Console} [opts.logger]
 */
export function createTunnelServer(opts = {}) {
   const wsPath = normalizePath(opts.wsPath || DEFAULT_WS_PATH);
   const responseTimeoutMs = opts.responseTimeoutMs ?? 120_000;
   const pingIntervalMs = opts.pingIntervalMs ?? 25_000;
   const log = opts.logger || console;
   const keys = (opts.keys || []).map((k) => ({ ...k, hash: sha(k.key) }));
   const serveStatic = opts.staticDir ? createStaticHandler(opts.staticDir, { spa: !!opts.spa }) : null;

   let connSeq = 0;
   let reqSeq = 0;
   /** @type {Map<string, any>} */
   const conns = new Map();
   /** routeKey → { conn, route } */
   const routes = new Map();

   const findKey = (provided) => {
      if (!provided) return null;
      const h = sha(provided);
      let found = null;
      for (const k of keys) if (crypto.timingSafeEqual(h, k.hash)) found = k; // no early exit
      return found;
   };

   const isReserved = (p) => pathMatches(wsPath, p) || pathMatches(RESERVED_PREFIX, p);

   const findRoute = (method, pathname) => {
      let best = null;
      for (const entry of routes.values()) {
         const { method: m, path: p } = entry.route;
         if (m !== "ALL" && m !== method && !(m === "GET" && method === "HEAD")) continue;
         if (!pathMatches(p, pathname)) continue;
         if (!best || p.length > best.route.path.length || (p.length === best.route.path.length && m !== "ALL")) best = entry;
      }
      return best;
   };

   const send = (conn, obj) => {
      if (conn.ws.readyState === 1) conn.ws.send(JSON.stringify(obj));
   };

   // ---------- HTTP side ----------

   const forwardedHeaders = (req) => {
      const headers = cleanHeaders(req.headers);
      const remote = req.socket.remoteAddress || "";
      headers["x-forwarded-for"] = opts.trustProxy && headers["x-forwarded-for"] ? `${headers["x-forwarded-for"]}, ${remote}` : remote;
      if (!opts.trustProxy || !headers["x-forwarded-host"]) headers["x-forwarded-host"] = req.headers.host || "";
      if (!opts.trustProxy || !headers["x-forwarded-proto"]) headers["x-forwarded-proto"] = req.socket.encrypted ? "https" : "http";
      return headers;
   };

   const proxy = (entry, req, res) => {
      const { conn, route } = entry;
      const id = (++reqSeq).toString(36);

      const headers = forwardedHeaders(req);

      const p = { res, timer: null, done: false };
      conn.pending.set(id, p);

      p.timer = setTimeout(() => {
         if (p.done) return;
         finish(conn, id);
         send(conn, { type: "request_abort", id });
         if (!res.headersSent) res.writeHead(504, { "content-type": "text/plain" }).end("Tunnel response timeout");
         else res.destroy();
      }, responseTimeoutMs);

      send(conn, { type: "request_start", id, route: routeKey(route), method: req.method, url: req.url, headers });

      req.on("data", (chunk) => {
         if (p.done || conn.ws.readyState !== 1) return;
         conn.ws.send(encodeChunk(id, chunk));
         if (conn.ws.bufferedAmount > WS_HIGH_WATER) {
            req.pause();
            const iv = setInterval(() => {
               if (p.done || conn.ws.readyState !== 1 || conn.ws.bufferedAmount < WS_HIGH_WATER / 2) {
                  clearInterval(iv);
                  req.resume();
               }
            }, 20);
         }
      });
      req.on("end", () => !p.done && send(conn, { type: "request_end", id }));
      // Browser went away before we finished → tell the client to drop the local request.
      res.on("close", () => {
         if (!p.done) {
            finish(conn, id);
            send(conn, { type: "request_abort", id });
         }
      });
   };

   const finish = (conn, id) => {
      const p = conn.pending.get(id);
      if (!p) return null;
      p.done = true;
      clearTimeout(p.timer);
      conn.pending.delete(id);
      return p;
   };

   // ---------- Upgrade (WebSocket etc.) side ----------
   // An upgrade travels as a request_start with `upgrade` set. The client answers with response_start
   // (101 → raw bytes flow both ways as body chunks until either side closes; anything else → a plain
   // HTTP response written onto the socket, then close).

   const writeHead = (socket, status, headers, extra = {}) => {
      let head = `HTTP/1.1 ${status} ${http.STATUS_CODES[status] || ""}\r\n`;
      for (const [k, v] of Object.entries({ ...headers, ...extra })) {
         for (const val of Array.isArray(v) ? v : [v]) {
            if (/[\r\n]/.test(k) || /[\r\n]/.test(String(val))) continue;
            head += `${k}: ${val}\r\n`;
         }
      }
      socket.write(head + "\r\n");
   };

   const rejectUpgrade = (socket, status, text) => {
      if (socket.destroyed) return;
      writeHead(socket, status, { "content-type": "text/plain", "content-length": Buffer.byteLength(text), connection: "close" });
      socket.end(text);
   };

   const proxyUpgrade = (entry, req, socket, head) => {
      const { conn, route } = entry;
      const id = (++reqSeq).toString(36);
      const headers = forwardedHeaders(req);
      const p = { socket, timer: null, done: false, headersSent: false };
      conn.pending.set(id, p);

      p.timer = setTimeout(() => {
         if (p.done || p.headersSent) return;
         finish(conn, id);
         send(conn, { type: "request_abort", id });
         rejectUpgrade(socket, 504, "Tunnel response timeout");
      }, responseTimeoutMs);

      send(conn, { type: "request_start", id, route: routeKey(route), method: req.method, url: req.url, headers, upgrade: String(req.headers.upgrade) });
      if (head?.length) conn.ws.send(encodeChunk(id, head));

      socket.setTimeout(0);
      socket.setNoDelay(true);
      socket.on("data", (chunk) => {
         if (p.done || conn.ws.readyState !== 1) return;
         conn.ws.send(encodeChunk(id, chunk));
         if (conn.ws.bufferedAmount > WS_HIGH_WATER) {
            socket.pause();
            const iv = setInterval(() => {
               if (p.done || conn.ws.readyState !== 1 || conn.ws.bufferedAmount < WS_HIGH_WATER / 2) {
                  clearInterval(iv);
                  socket.resume();
               }
            }, 20);
         }
      });
      socket.on("end", () => !p.done && send(conn, { type: "request_end", id }));
      socket.on("error", () => {});
      socket.on("close", () => {
         if (!p.done) {
            finish(conn, id);
            send(conn, { type: "request_abort", id });
         }
      });
   };

   const handleUpgrade = (req, socket, head) => {
      const pathname = requestPathname(req.url);
      const entry = isReserved(pathname) ? null : findRoute(req.method, pathname);
      if (!entry || entry.conn.ws.readyState !== 1) return rejectUpgrade(socket, 404, "Not found");
      if (!entry.conn.features.has("upgrade")) return rejectUpgrade(socket, 501, "Tunnel client does not support upgrades");
      proxyUpgrade(entry, req, socket, head);
   };

   const handleRequest = async (req, res) => {
      const t0 = Date.now();
      if (opts.accessLog) res.on("finish", () => log.log(`${req.method} ${req.url} ${res.statusCode} ${Date.now() - t0}ms`));

      const pathname = requestPathname(req.url);

      if (pathname === `${RESERVED_PREFIX}/health`) {
         res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ ok: true, clients: conns.size, routes: routes.size }));
         return;
      }

      const entry = isReserved(pathname) ? null : findRoute(req.method, pathname);
      if (entry && entry.conn.ws.readyState === 1) return proxy(entry, req, res);

      try {
         if (serveStatic && (await serveStatic(req, res, pathname))) return;
      } catch (e) {
         log.error("[static]", e);
      }
      if (!res.headersSent) res.writeHead(404, { "content-type": "text/plain" }).end("Not found");
   };

   // ---------- WebSocket side ----------

   const register = (conn, rawRoutes, features) => {
      if (Array.isArray(features)) for (const f of features) conn.features.add(String(f));
      const registered = [];
      const rejected = [];
      for (const raw of Array.isArray(rawRoutes) ? rawRoutes : []) {
         const route = normalizeRoute(raw);
         if (isReserved(route.path)) {
            rejected.push({ ...route, reason: "reserved path" });
            continue;
         }
         if (conn.key.prefixes && !conn.key.prefixes.some((pre) => pathMatches(pre, route.path))) {
            rejected.push({ ...route, reason: "path not allowed for this key" });
            continue;
         }
         const rk = routeKey(route);
         const prev = routes.get(rk);
         if (prev && prev.conn !== conn) {
            prev.conn.routes.delete(rk);
            send(prev.conn, { type: "route_taken_over", route, by: conn.id });
            log.log(`[tunnel] ${rk}: taken over ${prev.conn.id} → ${conn.id}`);
         }
         routes.set(rk, { conn, route });
         conn.routes.add(rk);
         registered.push(route);
      }
      log.log(`[tunnel] ${conn.id} registered: ${registered.map(routeKey).join(", ") || "-"}` + (rejected.length ? ` rejected: ${rejected.map((r) => `${routeKey(r)} (${r.reason})`).join(", ")}` : ""));
      send(conn, { type: "registered", routes: registered, rejected });
   };

   const onClientMessage = (conn, raw, isBinary) => {
      if (isBinary) {
         const d = decodeChunk(raw);
         const p = d && conn.pending.get(d.id);
         if (!p) return;
         if (p.socket) !p.socket.destroyed && p.socket.write(d.chunk);
         else if (!p.res.destroyed) p.res.write(d.chunk);
         return;
      }
      const msg = parseJson(raw);
      if (!msg) return;

      switch (msg.type) {
         case "register":
            return register(conn, msg.routes, msg.features);

         case "response_start": {
            const p = conn.pending.get(msg.id);
            if (!p) return;
            if (p.socket) {
               if (p.headersSent) return;
               p.headersSent = true;
               clearTimeout(p.timer);
               const status = Number(msg.status) || 502;
               if (status === 101) writeHead(p.socket, 101, msg.headers || {});
               else {
                  const h = cleanHeaders(msg.headers);
                  delete h["content-length"]; // body arrives de-chunked; the connection closes after it
                  writeHead(p.socket, status, h, { connection: "close" });
               }
               return;
            }
            if (p.res.headersSent) return;
            clearTimeout(p.timer); // timeout only covers time-to-headers; streams (SSE etc.) may run indefinitely
            try {
               p.res.writeHead(Number(msg.status) || 200, cleanHeaders(msg.headers));
            } catch (e) {
               finish(conn, msg.id);
               send(conn, { type: "request_abort", id: msg.id });
               p.res.writeHead(502, { "content-type": "text/plain" }).end("Bad response from tunnel client: " + e.message);
            }
            return;
         }

         case "response_end": {
            const p = finish(conn, msg.id);
            if (p?.socket) p.socket.end();
            else if (p) p.res.end();
            return;
         }

         case "response_error": {
            const p = finish(conn, msg.id);
            if (!p) return;
            if (p.socket) {
               if (!p.headersSent) rejectUpgrade(p.socket, 502, "Tunnel client error: " + (msg.message || "unknown"));
               else p.socket.destroy();
            } else if (!p.res.headersSent) p.res.writeHead(502, { "content-type": "text/plain" }).end("Tunnel client error: " + (msg.message || "unknown"));
            else p.res.destroy();
            return;
         }
      }
   };

   const onClientClose = (conn) => {
      clearInterval(conn.pingTimer);
      conns.delete(conn.id);
      for (const rk of conn.routes) if (routes.get(rk)?.conn === conn) routes.delete(rk);
      for (const id of [...conn.pending.keys()]) {
         const p = finish(conn, id);
         if (p.socket) {
            if (!p.headersSent) rejectUpgrade(p.socket, 502, "Tunnel disconnected");
            else p.socket.destroy();
         } else if (!p.res.headersSent) p.res.writeHead(502, { "content-type": "text/plain" }).end("Tunnel disconnected");
         else p.res.destroy();
      }
      log.log(`[tunnel] ${conn.id} disconnected (${conn.routes.size} routes dropped)`);
   };

   const wss = new WebSocketServer({ noServer: true, maxPayload: 64 * 1024 * 1024 });

   wss.on("connection", (ws, req, key) => {
      const conn = { id: `c${++connSeq}`, ws, key, routes: new Set(), features: new Set(), pending: new Map(), alive: true, pingTimer: null };
      conns.set(conn.id, conn);
      log.log(`[tunnel] ${conn.id} connected from ${req.socket.remoteAddress}`);

      ws.on("pong", () => (conn.alive = true));
      conn.pingTimer = setInterval(() => {
         if (!conn.alive) return ws.terminate();
         conn.alive = false;
         ws.ping();
      }, pingIntervalMs);

      ws.on("message", (raw, isBinary) => onClientMessage(conn, raw, isBinary));
      ws.on("close", () => onClientClose(conn));
      ws.on("error", (e) => log.log(`[tunnel] ${conn.id} ws error: ${e.message}`));
   });

   const server = http.createServer((req, res) => {
      handleRequest(req, res).catch((e) => {
         log.error("[http]", e);
         if (!res.headersSent) res.writeHead(500).end();
         else res.destroy();
      });
   });

   server.on("upgrade", (req, socket, head) => {
      if (requestPathname(req.url) !== wsPath) return handleUpgrade(req, socket, head);
      const key = findKey(extractKey(req));
      if (!key) {
         log.log(`[tunnel] rejected connection from ${req.socket.remoteAddress}: bad key`);
         socket.end("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\nContent-Length: 0\r\n\r\n");
         return;
      }
      wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req, key));
   });

   return {
      server,
      listen(port, host) {
         return new Promise((resolve) => server.listen(port, host, () => resolve(server.address())));
      },
      async close() {
         for (const c of conns.values()) c.ws.terminate();
         wss.close();
         server.closeAllConnections?.();
         await new Promise((r) => server.close(() => r()));
      },
      /** Snapshot of active routes (for debugging/tests). */
      routes: () => [...routes.values()].map((e) => ({ ...e.route, client: e.conn.id })),
   };
}
