import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import test from "node:test";
import { gzipSync } from "node:zlib";

import { disconnect, healthyGetMe, json, rawBotApiRequest, runProxyToExit, startHarness } from "./harness.mjs";

const TOKEN = "400001:transport-secret-1234567890";

test("a compressed cloud answer stays readable for the client", async (t) => {
  const payload = { ok: true, result: { id: 400001 } };
  const harness = await startHarness(t, {
    local: () => disconnect(),
    cloud: () => ({ stream(req, res) {
      const gzip = /gzip/u.test(req.headers["accept-encoding"] || "");
      const body = JSON.stringify(payload);
      res.writeHead(200, { "content-type": "application/json", ...(gzip ? { "content-encoding": "gzip" } : {}) });
      res.end(gzip ? gzipSync(body) : body);
    } }),
  });
  assert.deepEqual((await rawBotApiRequest(harness.proxyRoot, TOKEN, "getMe", {})).payload, payload);
});

test("a cancelled download does not mark local as down", async (t) => {
  const harness = await startHarness(t, {
    env: { LOCAL_UNHEALTHY_COOLDOWN_MS: "60000" },
    local: (request) => (request.kind !== "file" ? healthyGetMe(request) : { stream(req, res) {
      res.writeHead(200, { "content-length": "1000000" });
      res.write("начало");
    } }),
    cloud: () => json(500, { ok: false }),
  });
  const download = http.get(`${harness.proxyRoot}/file/bot${TOKEN}/documents/file.bin`);
  download.on("error", () => {});
  const [response] = await once(download, "response");
  response.on("error", () => {});
  await once(response, "data");
  download.destroy();
  await new Promise((resolve) => setTimeout(resolve, 100));
  assert.equal((await rawBotApiRequest(harness.proxyRoot, TOKEN, "getMe", {})).status, 200);
  assert.doesNotMatch(harness.output.value, /local=down/u);
});

test("a broken log output does not stop the proxy", async (t) => {
  const harness = await startHarness(t, { local: healthyGetMe, cloud: () => json(500, { ok: false }) });
  harness.child.stdout.destroy();
  harness.child.stderr.destroy();
  for (let attempt = 0; attempt < 5; attempt += 1) {
    assert.equal((await rawBotApiRequest(harness.proxyRoot, TOKEN, "getMe", {})).status, 200);
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
  assert.equal(harness.child.exitCode, null);
});

test("a mistyped setting stops the start instead of changing behaviour", async () => {
  for (const [name, value] of [["UPSTREAM_TIMEOUT_MS", "130s"], ["PORT", "0"], ["LOCAL_API_ROOT", "127.0.0.1:8081"]]) {
    const { code, output } = await runProxyToExit({ [name]: value });
    assert.notEqual(code, 0, name);
    assert.match(output, new RegExp(`Invalid ${name}`, "u"));
  }
});

test("ordinary calls share health evidence instead of probing one by one", async (t) => {
  const harness = await startHarness(t, {
    env: { LOCAL_HEALTH_TTL_MS: "60000" },
    local: (request) => healthyGetMe(request) || json(200, { ok: true, result: true }),
    cloud: () => json(500, { ok: false }),
  });
  await Promise.all(Array.from({ length: 5 }, () => rawBotApiRequest(harness.proxyRoot, TOKEN, "sendMessage", {})));
  await rawBotApiRequest(harness.proxyRoot, TOKEN, "sendMessage", {});
  assert.equal(harness.local.requests.filter((request) => request.method === "getMe").length, 1);
});
