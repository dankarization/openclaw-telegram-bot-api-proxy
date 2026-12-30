import assert from "node:assert/strict";
import test from "node:test";

import { UpdateBridge } from "../src/update-bridge.mjs";

const NOW = Date.parse("2026-07-25T00:00:00.000Z") / 1000;
const STALE = NOW - 7 * 60 * 60;
const TOKEN = "123:secret";
const EMPTY = Buffer.alloc(0);

const request = (offset) => ({ method: "GET", headers: {}, url: `/bot${TOKEN}/getUpdates${offset == null ? "" : `?offset=${offset}`}` });
const message = (updateId, date = NOW) => ({ update_id: updateId, message: { date, text: "x" } });
const ids = (updates) => updates.map((update) => update.update_id);

function setup(options = {}) {
  const bridge = new UpdateBridge({ now: () => NOW * 1000, skewMin: 1, fs: { readdirSync: () => [] }, ...options });
  return {
    bridge,
    localOffset: (offset) => bridge.localRequest(request(offset), TOKEN, EMPTY).req.url.split("offset=")[1],
    local(offset, updates) {
      const { updates: result, ...rest } = bridge.acceptLocal(request(offset), TOKEN, EMPTY, updates);
      return { ids: ids(result), ...rest };
    },
    cloudOffset: (offset, options) => bridge.cloudRequest(request(offset), TOKEN, EMPTY, options)?.req.url.split("offset=")[1],
    cloud: (offset, updates) => bridge.acceptCloud(request(offset), TOKEN, EMPTY, updates),
    replay: (offset) => ids(bridge.replayCloud(request(offset), TOKEN, EMPTY)),
  };
}

test("a seed restores the numbering and rejects malformed entries", () => {
  assert.equal(new UpdateBridge({ seed: "787878:5:1200, 797979:9:2000" }).seedCount, 2);
  for (const seed of [
    "1:5oops:1000", "1:1e3:1000", "1:5.9:1000", "1:9007199254740992:1000", "0:5:1000",
    "1:5:1000,1:6:1001", "1:5", "1:5:6:7", "1:5:6,,",
  ]) assert.throws(() => new UpdateBridge({ seed }), /LOCAL_UPDATE_STATE_SEED/u, seed);
});

test("updates at or below the client offset are dropped and acknowledged", () => {
  const { local } = setup({ skewMin: 1_000_000 });
  const untouched = [message(100), message(101)];
  assert.equal(setup().bridge.acceptLocal(request(100), TOKEN, EMPTY, untouched).updates, untouched);
  assert.deepEqual(local(101, untouched), { ids: [101], dropped: 1, ackOffset: 101 });
  assert.deepEqual(local(null, untouched), { ids: [100, 101], dropped: 0 });
});

test("a stored offset of the same bot raises the floor, a broken file is ignored", () => {
  const files = {
    "update-offset-default.json": { botId: "123", lastUpdateId: 150 },
    "update-offset-other.json": { botId: "999", lastUpdateId: 900 },
    "unrelated.json": { botId: "123", lastUpdateId: 999 },
  };
  const fs = { readdirSync: () => Object.keys(files), readFileSync: (path) => JSON.stringify(files[path.split("/").at(-1)]) };
  assert.deepEqual(setup({ fs }).local(100, [message(150), message(151)]).ids, [151]);
  const broken = { ...fs, readFileSync: () => "{broken" };
  assert.deepEqual(setup({ fs: broken }).local(100, [message(150), message(151)]).ids, [150, 151]);
});

test("a seeded bridge translates offsets and repeats an unconfirmed batch", () => {
  const { local, localOffset } = setup({ seed: "123:5:1200" });
  assert.equal(localOffset(1001), "6", "отставший offset клиента не откатывает очередь");
  assert.deepEqual(local(6, [message(6), message(7), message(8)]).ids, [1201, 1202, 1203]);
  assert.equal(localOffset(1201), "6");
  assert.deepEqual(local(6, [message(6), message(7), message(8)]).ids, [1201, 1202, 1203]);
  assert.equal(localOffset(1203), "8");
  assert.deepEqual(local(8, [message(7), message(8)]), { ids: [1203], dropped: 1, ackOffset: 8 });
  assert.equal(localOffset(null), "8", "без offset запрашивается всё неподтверждённое");
});

test("fresh updates far below the client offset switch local to its own numbering", () => {
  const { local, localOffset } = setup();
  assert.deepEqual(local(1000, [message(5)]), { ids: [], dropped: 1, ackOffset: 6 });
  assert.equal(localOffset(1000), "6");
  assert.deepEqual(local(6, [message(5), message(6)]).ids, [1000]);

  const stale = setup();
  stale.local(1000, [message(5, STALE)]);
  assert.equal(stale.bridge.localRequest(request(1000), TOKEN, EMPTY).req.url, request(1000).url);
});

test("cloud is polled only from a known position or explicitly from the start", () => {
  const { cloud, cloudOffset, replay } = setup();
  assert.equal(cloudOffset(1000), undefined);
  assert.equal(cloudOffset(1000, { fromStart: true }), "0");
  const edited = { update_id: 11, edited_message: { date: STALE, edit_date: NOW } };
  const callback = { update_id: 12, callback_query: { message: { date: STALE } } };
  assert.deepEqual(cloud(1000, [message(10, STALE), edited, callback]), [
    { ...edited, update_id: 1000 }, { ...callback, update_id: 1001 },
  ]);
  assert.deepEqual([replay(1000), replay(1001), replay(1002), replay(1000)], [[1000, 1001], [1001], [], []]);
  assert.equal(cloudOffset(1002), "13");
  assert.deepEqual(ids(cloud(1002, [message(12), message(13)])), [1002]);
});

test("stale cloud batches move the position without reaching the client", () => {
  const { cloud, cloudOffset } = setup();
  assert.deepEqual(cloud(1000, [message(1, STALE), message(2, STALE)]), []);
  assert.equal(cloudOffset(1000), "3");
  assert.deepEqual(ids(cloud(1000, [message(3)])), [1000]);
});

test("cloud reactions need a fresh date of their own", () => {
  const reaction = (updateId, date, type = "message_reaction") => ({ update_id: updateId, [type]: { date } });
  const updates = [reaction(18, STALE), reaction(19, "invalid", "message_reaction_count"), reaction(20, NOW)];
  assert.deepEqual(setup().cloud(1000, updates), [reaction(1000, NOW)]);
});

test("local and cloud never issue the same ID or skip each other's updates", () => {
  const { cloud, cloudOffset, local, localOffset } = setup({ seed: "123:5:999" });
  assert.deepEqual(ids(cloud(1000, [message(10)])), [1000]);
  assert.equal(localOffset(1001), "6", "offset после cloud не подтверждает невыданный local update");
  assert.deepEqual(local(6, [message(6), message(7)]).ids, [1001, 1002]);
  assert.equal(cloudOffset(1003), "11");
  assert.deepEqual(ids(cloud(1003, [message(11)])), [1003]);
});
