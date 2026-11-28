// Shared tunnel protocol helpers.
//
// Transport: one WebSocket per client, multiplexing many HTTP requests.
//   Text frames   — JSON control messages ({ type, id, ... }).
//   Binary frames — body chunks: `<id>:` ASCII prefix followed by raw bytes.
//
// client → server: register, response_start, response_end, response_error
// server → client: registered, route_taken_over, request_start, request_end, request_abort

import path from "node:path";

export const DEFAULT_WS_PATH = "/_ws_tunnel";
export const RESERVED_PREFIX = "/_tunnel";

const HOP_BY_HOP = new Set([
   "connection",
   "keep-alive",
   "proxy-authenticate",
   "proxy-authorization",
   "proxy-connection",
   "te",
   "trailer",
   "transfer-encoding",
   "upgrade",
]);

export function encodeChunk(id, chunk) {
   return Buffer.concat([Buffer.from(id + ":"), chunk]);
}

export function decodeChunk(raw) {
   const buf = Buffer.isBuffer(raw) ? raw : Array.isArray(raw) ? Buffer.concat(raw) : Buffer.from(raw);
   const sep = buf.indexOf(58); // ':'
   if (sep <= 0) return null;
   return { id: buf.subarray(0, sep).toString("ascii"), chunk: buf.subarray(sep + 1) };
}

export function parseJson(raw) {
   try {
      const msg = JSON.parse(raw.toString());
      return msg && typeof msg === "object" ? msg : null;
   } catch {
      return null;
   }
}

/** Drops hop-by-hop headers (incl. those listed in `Connection`). Keeps array values (set-cookie). */
export function cleanHeaders(headers) {
   const drop = new Set(HOP_BY_HOP);
   const conn = headers?.connection;
   if (typeof conn === "string") for (const h of conn.split(",")) drop.add(h.trim().toLowerCase());
   const out = {};
   for (const [k, v] of Object.entries(headers || {})) {
      if (v == null || drop.has(k.toLowerCase())) continue;
      out[k] = Array.isArray(v) ? v.map(String) : String(v);
   }
   return out;
}

/** "/api/" → "/api", "api" → "/api", "/" → "/". Resolves "." and ".." segments. */
export function normalizePath(p) {
   let s = path.posix.normalize("/" + String(p || "/"));
   if (s.length > 1 && s.endsWith("/")) s = s.slice(0, -1);
   return s;
}

/** Decoded + normalized request pathname, used for route matching (not for forwarding). */
export function requestPathname(url) {
   const raw = String(url || "/").split("?")[0];
   let decoded = raw;
   try {
      decoded = decodeURIComponent(raw);
   } catch {}
   return normalizePath(decoded);
}

/** Prefix match on path-segment boundaries: "/api" matches "/api" and "/api/x", not "/apix". */
export function pathMatches(prefix, pathname) {
   return prefix === "/" || pathname === prefix || pathname.startsWith(prefix + "/");
}

/** "/api" | { path, method } → { method: "ALL"|"GET"|..., path } */
export function normalizeRoute(route) {
   if (typeof route === "string") return { method: "ALL", path: normalizePath(route) };
   return {
      method: String(route?.method || "ALL").toUpperCase(),
      path: normalizePath(route?.path),
   };
}

export const routeKey = (r) => `${r.method} ${r.path}`;
