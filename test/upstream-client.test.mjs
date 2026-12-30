import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import test from "node:test";

import { forwardBuffered } from "../src/upstream-client.mjs";

async function upstream(t, handler) {
  const server = http.createServer(handler).listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  return `http://127.0.0.1:${server.address().port}`;
}

const request = { method: "POST", url: "/bot1:x/sendMessage?a=%2F", headers: { host: "proxy", connection: "close", "content-length": "999", "content-type": "application/json" } };

test("a buffered call keeps the request and the answer bytes", async (t) => {
  let seen;
  const root = await upstream(t, async (req, res) => {
    seen = { method: req.method, url: req.url, type: req.headers["content-type"], length: req.headers["content-length"] };
    seen.body = Buffer.concat(await req.toArray()).toString();
    res.writeHead(201, { "x-upstream": "yes" });
    res.end("ответ");
  });
  const { statusCode, headers, body } = await forwardBuffered(request, root, Buffer.from('{"a":1}'), { timeoutMs: 1000 });
  assert.deepEqual(seen, { method: "POST", url: request.url, type: "application/json", length: "7", body: '{"a":1}' });
  assert.deepEqual([statusCode, headers["x-upstream"], headers.connection, body.toString()], [201, "yes", undefined, "ответ"]);
});

test("a silent or stalled upstream ends with ETIMEDOUT", async (t) => {
  const root = await upstream(t, (req, res) => { if (req.url === "/stalled") res.write("начало"); });
  for (const url of ["/silent", "/stalled"]) {
    await assert.rejects(forwardBuffered({ ...request, url }, root, Buffer.alloc(0), { timeoutMs: 50 }), { code: /ETIMEDOUT|ECONNRESET/u });
  }
});

test("cancellation reaches the upstream request", async (t) => {
  const closed = Promise.withResolvers();
  const controller = new AbortController();
  const root = await upstream(t, (req, res) => {
    res.once("close", closed.resolve);
    controller.abort();
  });
  await assert.rejects(forwardBuffered(request, root, Buffer.from("{}"), { signal: controller.signal, timeoutMs: 1000 }), { name: "AbortError" });
  await closed.promise;
});
