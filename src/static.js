import fs from "node:fs";
import path from "node:path";

const MIME = {
   ".html": "text/html; charset=utf-8",
   ".htm": "text/html; charset=utf-8",
   ".css": "text/css; charset=utf-8",
   ".js": "text/javascript; charset=utf-8",
   ".mjs": "text/javascript; charset=utf-8",
   ".json": "application/json; charset=utf-8",
   ".map": "application/json; charset=utf-8",
   ".txt": "text/plain; charset=utf-8",
   ".md": "text/markdown; charset=utf-8",
   ".xml": "application/xml; charset=utf-8",
   ".csv": "text/csv; charset=utf-8",
   ".svg": "image/svg+xml",
   ".png": "image/png",
   ".jpg": "image/jpeg",
   ".jpeg": "image/jpeg",
   ".gif": "image/gif",
   ".webp": "image/webp",
   ".avif": "image/avif",
   ".ico": "image/x-icon",
   ".woff": "font/woff",
   ".woff2": "font/woff2",
   ".ttf": "font/ttf",
   ".otf": "font/otf",
   ".mp4": "video/mp4",
   ".webm": "video/webm",
   ".mp3": "audio/mpeg",
   ".ogg": "audio/ogg",
   ".wav": "audio/wav",
   ".pdf": "application/pdf",
   ".zip": "application/zip",
   ".wasm": "application/wasm",
   ".webmanifest": "application/manifest+json",
};

async function statFile(p) {
   try {
      const st = await fs.promises.stat(p);
      if (st.isFile()) return st;
      if (st.isDirectory()) {
         const idx = path.join(p, "index.html");
         const ist = await fs.promises.stat(idx).catch(() => null);
         if (ist?.isFile()) return Object.assign(ist, { resolved: idx });
      }
   } catch {}
   return null;
}

/**
 * Returns `(req, res, pathname) => Promise<boolean>` — true if the request was served.
 * `pathname` must already be decoded+normalized (see requestPathname()).
 */
export function createStaticHandler(root, { spa = false } = {}) {
   const base = path.resolve(root);

   return async (req, res, pathname) => {
      if (req.method !== "GET" && req.method !== "HEAD") return false;

      let file = path.join(base, pathname);
      if (file !== base && !file.startsWith(base + path.sep)) return false;

      let st = await statFile(file);
      if (!st && spa && !path.extname(pathname)) {
         file = path.join(base, "index.html");
         st = await statFile(file);
      }
      if (!st) return false;
      if (st.resolved) file = st.resolved;

      const etag = `W/"${st.size.toString(16)}-${Math.floor(st.mtimeMs).toString(16)}"`;
      res.setHeader("ETag", etag);
      res.setHeader("Last-Modified", st.mtime.toUTCString());
      res.setHeader("Content-Type", MIME[path.extname(file).toLowerCase()] || "application/octet-stream");

      if (req.headers["if-none-match"] === etag) {
         res.writeHead(304);
         res.end();
         return true;
      }

      res.setHeader("Content-Length", st.size);
      res.writeHead(200);
      if (req.method === "HEAD") {
         res.end();
         return true;
      }
      fs.createReadStream(file)
         .on("error", () => res.destroy())
         .pipe(res);
      return true;
   };
}
