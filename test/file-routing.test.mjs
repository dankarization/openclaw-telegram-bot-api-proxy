import assert from "node:assert/strict";
import test from "node:test";

import { FileRouter } from "../src/file-routing.mjs";

const LIMIT = 20 * 1024 * 1024;
const TOKEN = "111111:file-secret-value";
const OTHER_TOKEN = "222222:other-secret-value";

function router(options = {}) {
  return new FileRouter({ maxCloudBytes: LIMIT, pathTtlMs: 1000, fileIdTtlMs: 2000, ...options });
}

test("a local file keeps its source under the container and the host path", () => {
  const files = router({ pathFrom: "/container-data///", pathTo: "/host-data/" });
  const observe = (filePath) => files.observeGetFile(TOKEN, { file_path: filePath, file_size: 1024 }, "local");
  assert.equal(observe("/container-data/voice.ogg"), "/host-data/voice.ogg");
  assert.equal(observe("/container-data"), "/host-data");
  assert.equal(observe("/container-database/voice.ogg"), "/container-database/voice.ogg");
  for (const root of ["/container-data", "/host-data"]) {
    assert.deepEqual(files.downloadPolicy(TOKEN, `${root}/voice.ogg`), { allowed: false, reason: "file-source-local" });
  }
});

test("a cloud download needs a cloud source, a known size and the same bot", () => {
  const files = router({ pathFrom: "/a", pathTo: "/b" });
  assert.equal(files.observeGetFile(TOKEN, { file_path: "/a/doc.pdf", file_size: LIMIT }, "cloud"), "/a/doc.pdf");
  assert.equal(files.downloadPolicy("111111:rotated-secret", "/a/doc.pdf").allowed, true);
  assert.equal(files.downloadPolicy(OTHER_TOKEN, "/a/doc.pdf").reason, "file-size-unknown");
  files.observeGetFile(TOKEN, { file_path: "large", file_size: LIMIT + 1 }, "cloud");
  assert.equal(files.downloadPolicy(TOKEN, "large").reason, "file-too-large");
  files.observeGetFile(TOKEN, { file_path: "no-size" }, "cloud");
  assert.equal(files.downloadPolicy(TOKEN, "no-size").reason, "file-size-unknown");
});

test("sizes from updates decide whether getFile may use cloud", () => {
  const files = router();
  files.observeUpdates(TOKEN, [{
    update_id: 1,
    message: {
      photo: [{ file_id: "thumb", file_size: 512 }, { file_id: "small", file_size: 4096 }],
      reply_to_message: { document: { file_id: "large", file_size: LIMIT + 1 } },
      voice: { file_id: "unknown-size" },
    },
  }], "local");
  files.observeUpdates(TOKEN, [{ update_id: 2, message: { document: { file_id: "cloud" } } }], "cloud");
  const reasons = ["small", "large", "unknown-size", "cloud", "missing"].map((fileId) => {
    const { allowed, reason } = files.getFilePolicy(TOKEN, fileId);
    return [allowed, reason];
  });
  assert.deepEqual(reasons, [
    [true, "file-id-confirmed-small"],
    [false, "file-too-large"],
    [false, "file-id-source-local-size-unknown"],
    [true, "file-id-source-cloud"],
    [false, "file-id-source-unknown"],
  ]);
  assert.equal(files.getFilePolicy(OTHER_TOKEN, "small").reason, "file-id-source-unknown");
});

test("file metadata expires exactly at its own TTL", () => {
  let now = 10_000;
  const files = router({ now: () => now });
  files.observeGetFile(TOKEN, { file_path: "doc", file_size: 1 }, "cloud");
  files.observeUpdates(TOKEN, [{ document: { file_id: "doc", file_size: 1 } }], "local");
  const allowed = () => [files.downloadPolicy(TOKEN, "doc").allowed, files.getFilePolicy(TOKEN, "doc").allowed];
  now = 10_999;
  assert.deepEqual(allowed(), [true, true]);
  now = 11_000;
  assert.deepEqual(allowed(), [false, true]);
  now = 12_000;
  assert.deepEqual(allowed(), [false, false]);
});
