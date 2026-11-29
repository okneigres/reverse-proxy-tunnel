# reverse-proxy-tunnel

A Docker image that runs a web server which clients connect to over WebSocket. Each client that has a key **publishes its own paths**, and the server exposes them to the outside world through the tunnel. Clients don't need a public IP or any open ports.

It is a standalone service with a single dependency: `ws`.

```
 browser ──HTTP──▶ [ tunnel (this image) ] ◀──WS + key── [ client ] ──HTTP──▶ app
                    ├─ /hello   → tunnel                     (sidecar or a library inside a Node app)
                    ├─ /api     → tunnel
                    └─ anything else → static files from /srv/static, or 404
```

## Server

```yaml
services:
  tunnel:
    image: ghcr.io/okneigres/reverse-proxy-tunnel:latest
    ports: ["8080:8080"]
    environment:
      TUNNEL_KEYS: "admin-secret, hello-secret=/hello|/demo"
    volumes:
      - ./public:/srv/static:ro   # optional
```

| env | default | description |
|---|---|---|
| `TUNNEL_KEYS` | — | Keys, separated by commas or newlines. `key` allows any path. `key=/a\|/b` allows only these path prefixes. |
| `TUNNEL_KEYS_FILE` | — | A file with keys in the same format (works with Docker secrets). Added on top of `TUNNEL_KEYS`. |
| `PORT` | `8080` | |
| `STATIC_DIR` | `/srv/static` | Static files directory. If it doesn't exist, only tunnel routes and 404s are served. |
| `STATIC_SPA` | `0` | `1`: serve `index.html` for unknown paths that have no file extension. |
| `WS_PATH` | `/_ws_tunnel` | The path clients connect to. |
| `RESPONSE_TIMEOUT_MS` | `120000` | How long to wait for response **headers** from a client before returning 504. Once headers arrive, the timeout no longer applies, so streaming (SSE etc.) keeps working. |
| `TRUST_PROXY` | `0` | `1`: append to incoming `X-Forwarded-*` headers instead of overwriting them (use when the hub sits behind nginx/traefik/caddy). |
| `ACCESS_LOG` | `0` | `1`: log every request. |

Service endpoints: `GET /_tunnel/health` returns `{"ok":true,"clients":N,"routes":M}` and is also used by the image's HEALTHCHECK. Clients can't register the `/_tunnel/*` prefix or `WS_PATH`.

The image doesn't handle TLS. Put it behind your own reverse proxy and have clients connect to `wss://domain/_ws_tunnel`. The proxy must pass WebSocket upgrades through.

## Client: sidecar in any compose file

It's the same image, run with the `client` command:

```yaml
  my-tunnel:
    image: ghcr.io/okneigres/reverse-proxy-tunnel:latest
    command: ["client"]
    restart: unless-stopped
    environment:
      TUNNEL_URL: "wss://tunnel.example.com/_ws_tunnel"
      TUNNEL_KEY: "hello-secret"
      TUNNEL_ROUTES: "/hello, /demo=http://other-app:4000, GET /status"
      TUNNEL_TARGET: "http://my-app:3000"
```

| env | description |
|---|---|
| `TUNNEL_URL` | Hub address (`ws://` or `wss://`). |
| `TUNNEL_KEY` / `TUNNEL_KEY_FILE` | The key. |
| `TUNNEL_ROUTES` | Comma-separated paths. Each entry has the form `[METHOD ]/path[=target]`. |
| `TUNNEL_TARGET` | Default target for routes that don't set their own `=target`. |
| `PRESERVE_HOST` | `1`: forward the original `Host` header to the app. By default the target's host is used. |
| `REQUEST_TIMEOUT_MS` | Idle timeout for the local request. Default: 120000. |

## Client: library inside a Node app

```js
import { connectTunnel } from "reverse-proxy-tunnel/client";

const tunnel = connectTunnel({
  url: process.env.WEB_TUNNEL_URL,          // wss://.../_ws_tunnel
  key: process.env.WEB_TUNNEL_KEY,
  routes: ["/hello", { method: "GET", path: "/status" }],
  target: server,                           // an http.Server in this process, or "http://host:port"
});
tunnel.on("registered", ({ routes, rejected }) => console.log(routes, rejected));
// tunnel.close();
```

## Route semantics

- The route `/api` matches `/api` and `/api/...`, but not `/apix`.
- When several routes match, the longest prefix wins. If two routes have the same length, one with a specific method beats `ALL`. A `GET` route also matches `HEAD`.
- The app receives the **full original URL**, including the query string. The route prefix is not stripped. If the target has a path (`http://app/base`), that path is prepended.
- If two clients register the same route, the last one wins. The previous client gets a `route_taken_over` message.
- When a client disconnects, its routes are removed right away, and new requests fall through to static files or 404. Requests that were in flight get a 502.
- Paths are decoded and normalized (`..` is resolved) before matching. A key limited to `=/hello` can't claim anything outside `/hello`.

## Protocol

Each client uses one WebSocket, and HTTP requests are multiplexed over it. Authentication happens during the upgrade, via `Authorization: Bearer <key>`, `X-Tunnel-Key`, or `?key=`.

- **JSON messages:** `register`/`registered`, `request_start`/`request_end`/`request_abort`, and `response_start`/`response_end`/`response_error`.
- **Bodies:** sent in both directions as binary frames of the form `<id>:<bytes>`, streamed, with backpressure based on `bufferedAmount`.
- **Upgrades (WebSocket etc.):** an upgrade request travels as `request_start` with an `upgrade` field. The client opens the upgrade to its target and answers with `response_start`. On `101`, raw socket bytes flow in both directions as body frames until either side closes (`request_end`/`response_end` for half-close, `request_abort` for teardown). On any other status, the response is written to the browser and the connection is closed. The response-header timeout covers only the wait for that answer.
- **Features:** clients list what they support in `register` (`features: ["upgrade"]`). The hub refuses upgrades with `501` for routes owned by clients that don't announce `upgrade`, so older clients keep working.
- **Keepalive:** the server sends a ping every 25 s. The client reconnects with exponential backoff (up to 30 s) when the connection drops or no ping arrives for 70 s.

WebSocket and other `Upgrade` connections are proxied through the tunnel. Route matching is the same as for plain requests.

## Development

```sh
npm install
npm test                      # e2e: hub + client + test app
docker build -t reverse-proxy-tunnel .
docker compose -f docker-compose.example.yml up
curl localhost:8080/hello     # → hello from behind the tunnel
```
