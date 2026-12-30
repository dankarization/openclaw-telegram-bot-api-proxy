import assert from "node:assert/strict";
import test from "node:test";

import {
  canBufferRequest,
  capPollTimeout,
  copyHeaders,
  exactSafeNonNegativeInteger,
  isMultipartUploadRequest,
  parseInteger,
  parseRoute,
  requestParam,
  withParams,
} from "../src/request-parsing.mjs";

const EMPTY = Buffer.alloc(0);
const request = (url, type, extra = {}) => ({ method: "POST", url, headers: type ? { "content-type": type, ...extra } : extra });
const jsonBody = (value) => Buffer.from(JSON.stringify(value));

test("routes are read the way the local API reads them", () => {
  for (const [url, method] of [
    ["/bot123:secret/getUpdates?offset=1", "getUpdates"],
    ["/bot123%3Asecret/%67etUpdates", "getUpdates"],
    ["/bot123:secret/GETUPDATES", "getUpdates"],
    ["/bot123:secret/gEtFiLe", "getFile"],
    ["/bot123:secret/SETWEBHOOK", "setWebhook"],
    ["/bot123:secret/LOGOUT", "logOut"],
    ["/bot123:secret/editForumTopic", "editForumTopic"],
    ["/bot123:secret/sendMessage%3Fchat_id=1", "sendMessage"],
  ]) assert.deepEqual(parseRoute(url), { method, token: "123:secret" }, url);

  assert.deepEqual(parseRoute("/file/bot123:secret/folder%20name/a.ogg"), {
    method: "file", token: "123:secret", filePath: "folder name/a.ogg",
  });
  assert.equal(parseRoute("/file/bot123:secret//abs/a.ogg").filePath, "/abs/a.ogg");
  assert.deepEqual(parseRoute("/health"), { method: "unknown", token: "" });
  assert.match(parseRoute("/bot123:secret/bad%E0%A4%A").error, /percent-encoding/u);
  assert.match(parseRoute("/bot123:secret/test/getUpdates").error, /test-DC/u);
  for (const url of ["/bot123:secret", "/bot123:secret/", "/bot123:secret/?method=getUpdates"]) {
    assert.match(parseRoute(url).error, /must be present/u, url);
  }
});

test("offsets are parsed leniently while seed numbers must be exact", () => {
  assert.deepEqual(["42tail", "-9", 7, "x", null, undefined].map(parseInteger), [42, -9, 7, null, null, null]);
  assert.deepEqual(
    ["0", 42, "01", "-1", "1e3", "9007199254740992", null].map(exactSafeNonNegativeInteger),
    [0, 42, null, null, null, null, null],
  );
});

test("parameters come from the query first, then from a JSON or form body", () => {
  const url = "/bot1:x/getUpdates";
  assert.equal(requestParam(request(`${url}?offset=12`, "application/json"), jsonBody({ offset: 99 }), "offset"), "12");
  assert.equal(requestParam(request(url, "application/json; charset=utf-8"), jsonBody({ offset: -3 }), "offset"), -3);
  assert.equal(requestParam(request(url, "application/x-www-form-urlencoded"), Buffer.from("offset=33"), "offset"), "33");
  for (const body of [Buffer.from("{bad"), Buffer.from("null"), EMPTY]) {
    assert.equal(requestParam(request(url, "application/json"), body, "offset"), undefined);
  }
});

test("parameters are replaced where the request keeps them", () => {
  const url = "/bot1:x/getUpdates";
  const json = withParams(request(`${url}?keep=1`, "application/json"), jsonBody({ offset: 1, allowed_updates: ["message"] }), { offset: 20, timeout: 0 });
  assert.equal(json.req.url, `${url}?keep=1`);
  assert.deepEqual(JSON.parse(json.body), { offset: 20, allowed_updates: ["message"], timeout: 0 });

  const form = withParams(request(url, "application/x-www-form-urlencoded"), Buffer.from("timeout=90&keep=yes"), { timeout: 10 });
  assert.equal(form.body.toString(), "timeout=10&keep=yes");

  const query = withParams(request(`${url}?keep=yes`), EMPTY, { offset: 30 });
  assert.equal(query.req.url, `${url}?keep=yes&offset=30`);

  // Иначе старое значение из query победило бы новое из тела.
  const both = withParams(request(`${url}?offset=1`, "application/json"), jsonBody({ limit: 5 }), { offset: 40 });
  assert.equal(both.req.url, `${url}?offset=40`);

  const broken = Buffer.from("{bad");
  assert.deepEqual(withParams(request(url, "application/json"), broken, { offset: 5 }), {
    req: { ...request(url, "application/json"), url: `${url}?offset=5` }, body: broken,
  });
});

test("the poll timeout is only ever lowered", () => {
  const url = "/bot1:x/getUpdates";
  for (const query of ["", "?timeout=0", "?timeout=10"]) {
    const req = request(url + query);
    assert.equal(capPollTimeout(req, EMPTY, 10).req, req);
  }
  assert.equal(capPollTimeout(request(`${url}?timeout=90`), EMPTY, 10).req.url, `${url}?timeout=10`);
});

test("hop-by-hop headers are dropped", () => {
  assert.deepEqual(
    copyHeaders({ Connection: "close", HOST: "x", "Keep-Alive": "timeout=5", "Content-Type": "application/json", "x-custom": ["a", "b"] }),
    { "Content-Type": "application/json", "x-custom": ["a", "b"] },
  );
});

test("only small non-file requests are buffered", () => {
  const url = "/bot1:x/sendMessage";
  const buffered = (req, method = "sendMessage") => canBufferRequest(req, method, 8);
  assert.equal(buffered(request("/file/bot1:x/a.bin"), "file"), false);
  assert.equal(buffered(request(url, "Multipart/Form-Data; boundary=x", { "content-length": "1" })), false);
  assert.equal(buffered(request(url, "application/octet-stream", { "content-length": "8" })), true);
  assert.equal(buffered(request(url, "application/json", { "content-length": "9" })), false);
  assert.equal(buffered(request(url, "application/json")), true);
  assert.equal(buffered(request(url, "application/octet-stream")), false);
  assert.equal(isMultipartUploadRequest(request(url, "Multipart/Form-Data; boundary=x")), true);
});
