import assert from "node:assert/strict";
import test from "node:test";

import { createGetFileTrace, isTransientGetFileStatus } from "../src/getfile-diagnostics.mjs";

test("getFile correlation is stable per credential/file and isolated across credentials and process salts", () => {
  const trace = (token, fileId, salt = "test-process") => {
    const output = [];
    const result = createGetFileTrace({ token, salt, log: (line) => output.push(line) });
    result.start(fileId, { allowed: false, source: "local", fileSize: 4096 });
    return { fields: result.fields(), output: output.join("\n") };
  };
  const token = "123456:private-credential";
  const first = trace(token, "private-file-id");
  const second = trace(token, "private-file-id");
  const hash = (value) => value.fields.match(/fileHash=(\w+)/u)[1];
  assert.equal(hash(first), hash(second));
  assert.notEqual(first.fields, second.fields, "request IDs must be unique");
  assert.notEqual(hash(first), hash(trace("123456:rotated-credential", "private-file-id")));
  assert.notEqual(hash(first), hash(trace(token, "other-file")));
  assert.notEqual(hash(first), hash(trace(token, "private-file-id", "other-process")));
  assert.match(first.output, /botId=123456/u);
  assert.doesNotMatch(first.output, /private-credential|private-file-id/u);
});

test("getFile diagnostics retain status/timing and fixed error categories without arbitrary upstream content", async () => {
  const output = [];
  let now = 1000;
  const trace = createGetFileTrace({ token: "123456:secret", now: () => now, log: (line) => output.push(line) });
  trace.start("hidden-file", { allowed: false });
  const upstream = {
    statusCode: 429,
    body: Buffer.from(JSON.stringify({
      ok: false,
      error_code: 429,
      description: "Too Many Requests: secret /private/path Bearer private-bearer hidden-file",
      parameters: { retry_after: 7 },
      token: "not-a-log-field",
    })),
  };
  assert.equal(await trace.attempt({ target: "local", timeoutMs: 500, timeoutMode: "download-window" }, async () => {
    now += 37;
    return upstream;
  }), upstream);
  trace.finish("http-error", 429);
  trace.finish("success", 200);
  const logs = output.join("\n");
  assert.match(logs, /outcome=http-error status=429 durationMs=37 telegramErrorCode=429 telegramError=rate-limited retryAfterSeconds=7/u);
  assert.match(logs, /localAttempts=1 cloudAttempts=0 durationMs=37/u);
  assert.equal(output.filter((line) => line.includes("action=request-finish")).length, 1);
  assert.doesNotMatch(logs, /secret|private|Bearer|hidden-file|not-a-log-field/u);
});

test("getFile diagnostics distinguish client abort from an upstream timeout without logging error messages", async () => {
  const output = [];
  const controller = new AbortController();
  const trace = createGetFileTrace({ token: "invalid-token", log: (line) => output.push(line) });
  trace.start("file", { allowed: true });
  const upstreamError = Object.assign(new Error("sensitive endpoint"), { code: "ETIMEDOUT" });
  await assert.rejects(trace.attempt({ target: "local", timeoutMs: 1 }, () => Promise.reject(upstreamError)), upstreamError);
  controller.abort(new Error("sensitive disconnect reason"));
  await assert.rejects(trace.attempt({ target: "cloud", signal: controller.signal }, () => Promise.reject(controller.signal.reason)), controller.signal.reason);
  const logs = output.join("\n");
  assert.match(logs, /target=local action=attempt-finish attempt=1 outcome=upstream-error reason=ETIMEDOUT/u);
  assert.match(logs, /target=cloud action=attempt-finish attempt=1 outcome=client-abort/u);
  assert.match(logs, /botId=unknown/u);
  assert.doesNotMatch(logs, /sensitive|invalid-token/u);
});

test("only transient gateway/service statuses enter the added getFile status retry", () => {
  for (const status of [502, 503, 504]) assert.equal(isTransientGetFileStatus(status), true);
  for (const status of [200, 400, 401, 403, 404, 408, 429, 500, 501, 505]) {
    assert.equal(isTransientGetFileStatus(status), false, String(status));
  }
});

test("getFile trace accepts only local/cloud targets and numeric or fixed status/timeout fields", async () => {
  const output = [];
  const trace = createGetFileTrace({ token: "123456:secret", log: (line) => output.push(line) });
  let called = false;
  await assert.rejects(trace.attempt({ target: "private-target" }, async () => { called = true; }), /Unsupported getFile trace target/u);
  assert.equal(called, false);
  await trace.attempt({ target: "local", timeoutMs: "private-timeout", timeoutMode: "private-mode" }, async () => ({ statusCode: "private-status", body: Buffer.from("not json") }));
  trace.finish("private-outcome", "private-status");
  const logs = output.join("\n");
  assert.match(logs, /timeoutMs=unknown timeoutMode=unknown/u);
  assert.match(logs, /outcome=unknown status=unknown/u);
  assert.doesNotMatch(logs, /private-/u);
});
