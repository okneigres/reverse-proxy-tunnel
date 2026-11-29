import http from "node:http";
import https from "node:https";
import { EventEmitter } from "node:events";
import WebSocket from "ws";
import { cleanHeaders, decodeChunk, encodeChunk, normalizeRoute, parseJson, routeKey } from "./protocol.js";

const WS_HIGH_WATER = 8 * 1024 * 1024;

/**
 * target: "http://app:3000" | "https://host/base" | http.Server (proxied via 127.0.0.1:<its port>)
 */
function resolveTarget(target) {
   if (!target) throw new Error("tunnel route has no target");
   if (typeof target === "string") return new URL(target);
   if (typeof target.address === "function") {
      const addr = target.address();
      if (!addr || typeof addr === "string") throw new Error("http.Server target is not listening on a TCP port");
      return new URL(`http://127.0.0.1:${addr.port}`);
   }
   throw new Error("unsupported target: " + target);
}

/**
 * Connects to a tunnel server and exposes local HTTP endpoints under the given paths.
 *
 * @param {object} opts
 * @param {string} opts.url     ws(s)://hub/_ws_tunnel
 * @param {string} opts.key     access key
 * @param {Array<string | {path:string, method?:string, target?:string|import("http").Server}>} opts.routes
 * @param {string | import("http").Server} [opts.target]  default target for routes without their own
 * @param {boolean} [opts.preserveHost]   forward original Host header instead of the target's host
 * @param {number} [opts.reconnectMs]     base reconnect delay (exponential backoff up to 30s)
 * @param {number} [opts.requestTimeoutMs] local request inactivity timeout
 * @param {number} [opts.heartbeatTimeoutMs] reconnect if the server sends no ping for this long
 * @param {Console} [opts.logger]
 * @returns {EventEmitter & { close(): void }}  events: "registered" ({routes, rejected}), "disconnected", "route_taken_over"
 */
export function connectTunnel(opts) {
   const log = opts.logger || console;
   const baseDelay = opts.reconnectMs ?? 1000;
   const requestTimeoutMs = opts.requestTimeoutMs ?? 120_000;
   const heartbeatTimeoutMs = opts.heartbeatTimeoutMs ?? 70_000;

   const routes = (opts.routes || []).map((r) => {
      const n = normalizeRoute(r);
      return { ...n, target: (typeof r === "object" && r.target) || opts.target };
   });
   if (!routes.length) throw new Error("connectTunnel: no routes");
   for (const r of routes) if (!r.target) throw new Error(`connectTunnel: route ${r.path} has no target`);
   const rk2route = new Map(routes.map((r) => [routeKey(r), r]));

   const emitter = new EventEmitter();
   emitter.on("error", () => {}); // never crash the host process on emitted errors

   let ws = null;
   let closed = false;
   let attempt = 0;
   let reconnectTimer = null;
   let heartbeatTimer = null;
   /** id → { req, res? } */
   const pending = new Map();

   const send = (obj) => ws?.readyState === 1 && ws.send(JSON.stringify(obj));

   const dropAll = () => {
      for (const p of pending.values()) {
         p.req.destroy();
         p.res?.destroy();
         p.socket?.destroy();
      }
      pending.clear();
   };

   const scheduleReconnect = () => {
      if (closed || reconnectTimer) return;
      const delay = Math.min(30_000, baseDelay * 2 ** Math.min(attempt++, 5));
      reconnectTimer = setTimeout(() => {
         reconnectTimer = null;
         connect();
      }, delay);
   };

   const armHeartbeat = () => {
      clearTimeout(heartbeatTimer);
      heartbeatTimer = setTimeout(() => {
         log.log("[tunnel-client] no heartbeat from server, reconnecting");
         ws?.terminate();
      }, heartbeatTimeoutMs);
   };

   const startRequest = (msg) => {
      const id = msg.id;
      const fail = (message) => {
         if (!pending.has(id)) return;
         pending.delete(id);
         send({ type: "response_error", id, message });
      };

      const route = rk2route.get(msg.route);
      let target;
      try {
         target = resolveTarget(route?.target);
      } catch (e) {
         return send({ type: "response_error", id, message: e.message });
      }

      const headers = cleanHeaders(msg.headers);
      if (!opts.preserveHost) headers.host = target.host;
      if (msg.upgrade) {
         headers.connection = "Upgrade";
         headers.upgrade = String(msg.upgrade);
      }
      const basePath = target.pathname.replace(/\/$/, "");
      const lib = target.protocol === "https:" ? https : http;

      const req = lib.request({
         protocol: target.protocol,
         hostname: target.hostname,
         port: target.port || undefined,
         method: msg.method,
         path: basePath + (msg.url || "/"),
         headers,
      });
      pending.set(id, { req, upgrade: !!msg.upgrade, early: [] });
      if (msg.upgrade) req.end(); // upgrade requests carry no body; bytes after 101 go to the socket

      req.setTimeout(requestTimeoutMs, () => req.destroy(new Error("local request timeout")));
      req.on("error", (e) => fail(e.message));

      // 101 Switching Protocols: from here on raw bytes flow both ways as body chunks.
      req.on("upgrade", (res, socket, head) => {
         const p = pending.get(id);
         if (!p) return socket.destroy();
         p.socket = socket;
         for (const chunk of p.early.splice(0)) socket.write(chunk);
         socket.setTimeout(0);
         socket.setNoDelay(true);
         send({ type: "response_start", id, status: 101, headers: res.headers });
         const forward = (chunk) => {
            if (ws?.readyState !== 1 || !pending.has(id)) return socket.destroy();
            ws.send(encodeChunk(id, chunk));
            if (ws.bufferedAmount > WS_HIGH_WATER) {
               socket.pause();
               const sock = ws;
               const iv = setInterval(() => {
                  if (sock.readyState !== 1 || sock.bufferedAmount < WS_HIGH_WATER / 2) {
                     clearInterval(iv);
                     socket.resume();
                  }
               }, 20);
            }
         };
         if (head?.length) forward(head);
         socket.on("data", forward);
         socket.on("error", (e) => fail(e.message));
         socket.on("close", () => {
            if (!pending.delete(id)) return;
            send({ type: "response_end", id });
         });
      });

      req.on("response", (res) => {
         const p = pending.get(id);
         if (!p) return res.destroy();
         p.res = res;
         send({ type: "response_start", id, status: res.statusCode, headers: cleanHeaders(res.headers) });

         res.on("data", (chunk) => {
            if (ws?.readyState !== 1 || !pending.has(id)) return res.destroy();
            ws.send(encodeChunk(id, chunk));
            if (ws.bufferedAmount > WS_HIGH_WATER) {
               res.pause();
               const sock = ws;
               const iv = setInterval(() => {
                  if (sock.readyState !== 1 || sock.bufferedAmount < WS_HIGH_WATER / 2) {
                     clearInterval(iv);
                     res.resume();
                  }
               }, 20);
            }
         });
         res.on("end", () => {
            if (!pending.delete(id)) return;
            send({ type: "response_end", id });
         });
         res.on("error", (e) => fail(e.message));
      });
   };

   const onMessage = (raw, isBinary) => {
      if (isBinary) {
         const d = decodeChunk(raw);
         const p = d && pending.get(d.id);
         if (p?.socket) p.socket.write(d.chunk);
         else if (p?.upgrade) p.early.push(d.chunk);
         else if (p) p.req.write(d.chunk);
         return;
      }
      const msg = parseJson(raw);
      if (!msg) return;

      switch (msg.type) {
         case "registered":
            attempt = 0;
            log.log(`[tunnel-client] registered: ${(msg.routes || []).map(routeKey).join(", ") || "-"}`);
            for (const r of msg.rejected || []) log.log(`[tunnel-client] REJECTED ${routeKey(r)}: ${r.reason}`);
            emitter.emit("registered", { routes: msg.routes || [], rejected: msg.rejected || [] });
            return;
         case "route_taken_over":
            log.log(`[tunnel-client] route ${routeKey(msg.route)} taken over by another client`);
            emitter.emit("route_taken_over", msg.route);
            return;
         case "request_start":
            return startRequest(msg);
         case "request_end": {
            const p = pending.get(msg.id);
            if (p?.socket) p.socket.end();
            else if (p && !p.upgrade) p.req.end();
            return;
         }
         case "request_abort": {
            const p = pending.get(msg.id);
            if (!p) return;
            pending.delete(msg.id);
            p.req.destroy();
            p.res?.destroy();
            p.socket?.destroy();
            return;
         }
      }
   };

   const connect = () => {
      if (closed) return;
      const sock = new WebSocket(opts.url, { headers: { authorization: `Bearer ${opts.key}` } });
      ws = sock;

      sock.on("open", () => {
         log.log(`[tunnel-client] connected to ${opts.url}`);
         armHeartbeat();
         sock.send(JSON.stringify({ type: "register", routes: routes.map(({ method, path }) => ({ method, path })), features: ["upgrade"] }));
      });
      sock.on("ping", armHeartbeat);
      sock.on("message", onMessage);
      sock.on("unexpected-response", (_req, res) => {
         log.log(`[tunnel-client] server refused connection: HTTP ${res.statusCode}` + (res.statusCode === 401 ? " (bad key)" : ""));
         sock.terminate();
      });
      sock.on("error", (e) => log.log(`[tunnel-client] ws error: ${e.message}`));
      sock.on("close", () => {
         clearTimeout(heartbeatTimer);
         if (ws === sock) {
            dropAll();
            emitter.emit("disconnected");
            scheduleReconnect();
         }
      });
   };

   connect();

   emitter.close = () => {
      closed = true;
      clearTimeout(reconnectTimer);
      clearTimeout(heartbeatTimer);
      dropAll();
      ws?.close();
   };
   return emitter;
}
