import assert from "node:assert/strict";
import test from "node:test";
import { setFlagsFromString } from "node:v8";
import { runInNewContext } from "node:vm";

import { PerBotPollCoordinator } from "../src/per-bot-poll-coordinator.mjs";

const nextTurn = () => new Promise((resolve) => setImmediate(resolve));
const noBody = async () => {};

test("one bot is polled in order while other bots run in parallel", async () => {
  const coordinator = new PerBotPollCoordinator();
  const gate = Promise.withResolvers();
  const events = [];
  const poll = (name, wait) => async (body) => {
    events.push(`${name}:start:${body}`);
    await wait;
    events.push(`${name}:end`);
    return name;
  };
  const first = coordinator.run("1", async () => "a", poll("first", gate.promise));
  const second = coordinator.run("1", async () => "b", poll("second"));
  const other = coordinator.run("2", async () => "c", poll("other"));
  assert.equal(await other, "other");
  assert.equal(events.includes("second:start:b"), false);
  gate.resolve();
  assert.deepEqual(await Promise.all([first, second]), ["first", "second"]);
  assert.deepEqual(events.filter((event) => !event.startsWith("other")), ["first:start:a", "first:end", "second:start:b", "second:end"]);
});

test("the place is taken before the body is read and is freed afterwards", async () => {
  const coordinator = new PerBotPollCoordinator(1);
  const body = Promise.withResolvers();
  const running = [coordinator.run("1", () => body.promise, noBody), coordinator.run("1", () => body.promise, noBody)];
  await assert.rejects(coordinator.run("1", noBody, noBody), { code: "POLL_QUEUE_FULL" });
  body.reject(new Error("broken body"));
  assert.deepEqual((await Promise.allSettled(running)).map(({ status }) => status), ["rejected", "rejected"]);
  assert.equal(await coordinator.run("1", noBody, async () => "next"), "next");
});

test("a waiting poll can be cancelled, a started one finishes under the lock", async () => {
  const coordinator = new PerBotPollCoordinator(1);
  const gate = Promise.withResolvers();
  const client = new AbortController();
  const events = [];
  const active = coordinator.run("1", noBody, async () => {
    await gate.promise;
    events.push("active");
  }, client.signal);
  await nextTurn();
  const waiting = coordinator.run("1", noBody, async () => events.push("cancelled"), client.signal);
  await nextTurn();
  client.abort(new Error("client left"));
  await assert.rejects(waiting, /client left/u);
  // Отменённый запрос освобождает место сразу, не дожидаясь активного.
  const next = coordinator.run("1", noBody, async () => events.push("next"));
  gate.resolve();
  await Promise.all([active, next]);
  assert.deepEqual(events, ["active", "next"]);
});

test("a failed poll does not block the next one", async () => {
  const coordinator = new PerBotPollCoordinator();
  const failed = coordinator.run("1", noBody, async () => { throw new Error("upstream timeout"); });
  const next = coordinator.run("1", noBody, async () => "ok");
  await assert.rejects(failed, /upstream timeout/u);
  assert.equal(await next, "ok");
});

test("shutdown aborts active, waiting and new polls", async () => {
  const coordinator = new PerBotPollCoordinator();
  const active = coordinator.run("1", noBody, (body, signal) => new Promise((resolve, reject) => {
    signal.addEventListener("abort", () => reject(signal.reason));
  }));
  const waiting = coordinator.run("1", noBody, noBody);
  await nextTurn();
  coordinator.close(new Error("shutdown"));
  for (const poll of [active, waiting, coordinator.run("1", noBody, noBody)]) await assert.rejects(poll, /shutdown/u);
});

test("a cancelled waiting poll releases its body before the active one finishes", async () => {
  setFlagsFromString("--expose-gc");
  const collect = runInNewContext("gc");
  const coordinator = new PerBotPollCoordinator(1);
  const gate = Promise.withResolvers();
  const active = coordinator.run("1", noBody, () => gate.promise);
  await nextTurn();
  const bodies = [];
  for (let i = 0; i < 5; i += 1) {
    const client = new AbortController();
    const waiting = coordinator.run("1", async () => {
      const body = Buffer.alloc(4 << 20);
      bodies.push(new WeakRef(body));
      return body;
    }, noBody, client.signal);
    await nextTurn();
    client.abort(new Error("client left"));
    await assert.rejects(waiting, /client left/u);
  }
  await nextTurn();
  collect();
  assert.deepEqual(bodies.map((body) => body.deref()?.length), [undefined, undefined, undefined, undefined, undefined]);
  gate.resolve("done");
  assert.equal(await active, "done");
});
