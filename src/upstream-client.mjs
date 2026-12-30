import http from "node:http";
import https from "node:https";

import { copyHeaders } from "./request-parsing.mjs";

function open(req, root, headers, signal, onResponse) {
  const url = new URL(root + req.url);
  const client = url.protocol === "https:" ? https : http;
  return client.request(url, { method: req.method, headers, signal }, onResponse);
}

function timeoutError() {
  return Object.assign(new Error("upstream timeout"), { code: "ETIMEDOUT" });
}

export function forwardBuffered(req, root, body, { signal, timeoutMs }) {
  return new Promise((resolve, reject) => {
    // Proxy сам разбирает JSON ответа, поэтому просит его без сжатия.
    const headers = { ...copyHeaders(req.headers), "accept-encoding": "identity" };
    if (body.length > 0) headers["content-length"] = String(body.length);
    else delete headers["content-length"];
    const upstreamReq = open(req, root, headers, signal, (upstreamRes) => {
      const chunks = [];
      upstreamRes.on("data", (chunk) => chunks.push(chunk));
      upstreamRes.on("error", reject);
      upstreamRes.on("end", () => resolve({
        statusCode: upstreamRes.statusCode,
        headers: copyHeaders(upstreamRes.headers),
        body: Buffer.concat(chunks),
      }));
    });
    const timer = setTimeout(() => upstreamReq.destroy(timeoutError()), timeoutMs);
    upstreamReq.on("close", () => clearTimeout(timer));
    upstreamReq.on("error", reject);
    upstreamReq.end(body);
  });
}

// timeoutMs здесь ограничивает простой, а не всю передачу большого файла.
export function forwardStreaming(req, res, root, { signal, timeoutMs }) {
  return new Promise((resolve, reject) => {
    const upstreamReq = open(req, root, copyHeaders(req.headers), signal, (upstreamRes) => {
      upstreamRes.on("error", reject);
      upstreamRes.on("end", () => resolve(upstreamRes.statusCode));
      res.writeHead(upstreamRes.statusCode, copyHeaders(upstreamRes.headers));
      upstreamRes.pipe(res);
    });
    upstreamReq.setTimeout(timeoutMs, () => upstreamReq.destroy(timeoutError()));
    upstreamReq.on("error", reject);
    req.pipe(upstreamReq);
  });
}
