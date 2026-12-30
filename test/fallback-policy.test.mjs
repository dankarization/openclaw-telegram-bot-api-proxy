import assert from "node:assert/strict";
import test from "node:test";

import { cloudPolicy, isRepeatable, retryInCloudAfterStatus } from "../src/fallback-policy.mjs";

const json = { headers: { "content-type": "application/json" } };
const multipart = { headers: { "content-type": "Multipart/Form-Data; boundary=x" } };
const enabled = { cloudFallback: true, cloudPollFallback: true };

test("cloud is refused for disabled, owner-changing and multipart calls", () => {
  assert.equal(cloudPolicy("sendMessage", json, enabled).allowed, true);
  assert.equal(cloudPolicy("getMe", json, { ...enabled, cloudFallback: false }).reason, "fallback-disabled");
  const noPolls = { ...enabled, cloudPollFallback: false };
  assert.equal(cloudPolicy("getUpdates", json, noPolls).reason, "cloud-getupdates-fallback-disabled");
  assert.equal(cloudPolicy("getMe", json, noPolls).allowed, true);
  for (const method of ["close", "logOut", "setWebhook"]) {
    assert.equal(cloudPolicy(method, json, enabled).reason, "local-only-method", method);
  }
  assert.equal(cloudPolicy("sendDocument", multipart, enabled).reason, "multipart-upload-local-only");
});

test("cloud repeats an answered call only when local did not execute it or a repeat is harmless", () => {
  for (const status of [401, 404]) assert.equal(retryInCloudAfterStatus("sendMessage", status), true);
  for (const status of [200, 400, 403, 409, 429]) assert.equal(retryInCloudAfterStatus("getMe", status), false);
  for (const method of ["getMe", "editMessageText", "deleteMessage", "SETMESSAGEREACTION", "sendChatAction"]) {
    assert.equal(retryInCloudAfterStatus(method, 503), true, method);
  }
  for (const method of ["sendMessage", "sendDocument", "createForumTopic"]) {
    assert.equal(retryInCloudAfterStatus(method, 503), false, method);
  }
});

test("calls that create something are not repeatable", () => {
  for (const method of ["getChat", "editForumTopic", "setMyName", "sendChatAction", "sendMessageDraft"]) {
    assert.equal(isRepeatable(method), true, method);
  }
  for (const method of ["sendMessage", "sendPhoto", "createForumTopic", "forwardMessage", "copyMessage", "refundStarPayment"]) {
    assert.equal(isRepeatable(method), false, method);
  }
});
