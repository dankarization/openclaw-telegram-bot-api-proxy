import assert from "node:assert/strict";
import test from "node:test";

import { delayed, disconnect, healthyGetMe, json, rawBotApiRequest, startHarness } from "./harness.mjs";

const NOW = Math.floor(Date.now() / 1000);
const ALLOWED_UPDATES = ["message", "message_reaction", "widget_query"];

// Все типы Update из Bot API 10.5; неизвестный прокси тип добавлен последним.
const UPDATE_TYPES = [
  "message", "edited_message", "channel_post", "edited_channel_post", "business_connection",
  "business_message", "edited_business_message", "deleted_business_messages", "guest_message",
  "message_reaction", "message_reaction_count", "inline_query", "chosen_inline_result", "callback_query",
  "widget_query", "shared_widget_query", "shipping_query", "pre_checkout_query", "purchased_paid_media",
  "poll", "poll_answer", "my_chat_member", "chat_member", "chat_join_request", "chat_boost",
  "removed_chat_boost", "managed_bot", "subscription", "stopped_message_generation", "type_from_the_future",
];

const supergroup = { id: -1001234567890, type: "supergroup", is_forum: true, title: "Forum" };
const privateChat = { id: 4242, type: "private", first_name: "Tester" };

function message(messageId, chat, fields) {
  return { message: { message_id: messageId, message_thread_id: 77, is_topic_message: true, date: NOW, chat, ...fields } };
}

// Служебные сообщения о темах вперемешку с текстом, чтобы проверить и порядок.
const topicEvents = [supergroup, privateChat].flatMap((chat) => [
  message(1, chat, { forum_topic_created: { name: "Новая тема", icon_color: 7322096, is_name_implicit: true } }),
  message(2, chat, { text: "между событиями" }),
  message(3, chat, { forum_topic_edited: { name: "Имя 🚀" } }),
  message(4, chat, { forum_topic_edited: { icon_custom_emoji_id: "" } }),
  message(5, chat, { forum_topic_closed: {} }),
  message(6, chat, { forum_topic_reopened: {} }),
]);

const numbered = (events, first) => events.map((event, index) => ({ update_id: first + index, ...event }));

function poll(harness, token, offset) {
  return rawBotApiRequest(harness.proxyRoot, token, "getUpdates", {
    offset, timeout: 0, limit: 100, allowed_updates: ALLOWED_UPDATES,
  });
}

// Очередь Telegram: отдаёт всё, начиная с offset, и забывает подтверждённое.
function queue(updates) {
  const requests = [];
  let pending = updates;
  return {
    requests,
    answer(request) {
      const body = JSON.parse(request.body);
      requests.push(body);
      pending = pending.filter((update) => update.update_id >= body.offset);
      return json(200, { ok: true, result: pending });
    },
  };
}

test("every Bot API update type reaches the client unchanged", async (t) => {
  const token = "300001:update-types-secret-1234567890";
  const updates = UPDATE_TYPES.map((type, index) => ({
    update_id: 10 + index,
    [type]: { id: `${type}-id`, date: NOW, chat: supergroup, nested: { emoji: "👍", empty: "", none: null } },
  }));
  const local = queue(updates);
  const harness = await startHarness(t, {
    captureBodies: true,
    local: (request) => (request.method === "getUpdates" ? local.answer(request) : healthyGetMe(request)),
    cloud: () => json(500, { ok: false }),
  });
  const expected = updates.map((update) => {
    // OpenClaw обрабатывает только message, поэтому копия добавляется рядом с оригиналом.
    const alias = update.business_message ?? update.guest_message;
    return alias ? { ...update, message: alias } : update;
  });
  assert.deepEqual((await poll(harness, token, 10)).payload, { ok: true, result: expected });
});

test("forum topic events survive the local path, the ID bridge and a replay", async (t) => {
  for (const [token, seed, first] of [
    ["300002:topics-local-secret-1234567890", "", 6],
    ["300003:topics-bridge-secret-1234567890", "300003:5:1200", 1201],
  ]) {
    const local = queue(numbered(topicEvents, 6));
    const harness = await startHarness(t, {
      captureBodies: true,
      env: { LOCAL_UPDATE_STATE_SEED: seed },
      local: (request) => (request.method === "getUpdates" ? local.answer(request) : healthyGetMe(request)),
      cloud: () => json(500, { ok: false }),
    });
    const expected = numbered(topicEvents, first);
    assert.deepEqual((await poll(harness, token, first)).payload.result, expected);
    assert.deepEqual((await poll(harness, token, first)).payload.result, expected, "повтор без подтверждения");
    assert.deepEqual((await poll(harness, token, first + 3)).payload.result, expected.slice(3), "частичное подтверждение");
    assert.deepEqual(local.requests.map((body) => body.offset), [6, 6, 9]);
    for (const body of local.requests) assert.deepEqual(body.allowed_updates, ALLOWED_UPDATES);
  }
});

test("service events get no text while unreadable content gets a note", async (t) => {
  // Служебные поля Message из Bot API 10.5.
  const service = [
    "new_chat_members", "left_chat_member", "chat_owner_left", "chat_owner_changed", "new_chat_title",
    "new_chat_photo", "delete_chat_photo", "group_chat_created", "supergroup_chat_created", "channel_chat_created",
    "message_auto_delete_timer_changed", "migrate_to_chat_id", "migrate_from_chat_id", "pinned_message",
    "successful_payment", "refunded_payment", "users_shared", "chat_shared", "gift", "unique_gift", "gift_upgrade_sent",
    "connected_website", "write_access_allowed", "passport_data", "proximity_alert_triggered", "boost_added",
    "chat_background_set", "checklist_tasks_done", "checklist_tasks_added", "community_chat_added",
    "community_chat_joined", "community_chat_removed", "direct_message_price_changed", "forum_topic_created",
    "forum_topic_edited", "forum_topic_closed", "forum_topic_reopened", "general_forum_topic_hidden",
    "general_forum_topic_unhidden", "giveaway_created", "giveaway_completed", "managed_bot_created",
    "paid_message_price_changed", "paid_messages_waived", "poll_option_added", "poll_option_deleted",
    "suggested_post_approved", "suggested_post_approval_failed", "suggested_post_declined", "suggested_post_paid",
    "suggested_post_refunded", "ton_wallet_transfer", "video_chat_scheduled", "video_chat_started", "video_chat_ended",
    "video_chat_participants_invited", "web_app_data",
  ].map((field) => message(1, supergroup, { [field]: { name: "x" } }));
  // Опрос и кубик OpenClaw показывает сам, поэтому пометка скрыла бы их содержимое.
  const readable = ["poll", "dice", "contact", "location", "photo"].map((field) => message(2, privateChat, { [field]: { name: "x" } }));
  const unreadable = ["checklist", "game", "giveaway", "giveaway_winners", "invoice", "paid_media", "story", "widget"];
  const events = [
    ...service,
    ...readable,
    message(3, privateChat, { widget: {}, caption: "подпись" }),
    ...unreadable.map((field) => message(4, privateChat, { [field]: { name: "x" } })),
  ];
  const expected = events.map((event, index) => {
    const field = unreadable[index - (events.length - unreadable.length)];
    return field ? { message: { ...event.message, text: `[Telegram content received: ${field}]` } } : event;
  });
  for (const source of ["local", "cloud"]) {
    const harness = await startHarness(t, {
      env: {
        ENABLE_CLOUD_GETUPDATES_FALLBACK: "1",
        ENABLE_CLOUD_GETUPDATES_ON_LOCAL_EMPTY: "1",
        CLOUD_PENDING_FALLBACK_DELAY_MS: "0",
      },
      local: (request) => (request.method === "getUpdates"
        ? json(200, { ok: true, result: source === "local" ? numbered(events, 1000) : [] })
        : healthyGetMe(request)),
      cloud: (request) => json(200, {
        ok: true,
        result: request.method === "getUpdates" ? numbered(events, 10) : { pending_update_count: 1 },
      }),
    });
    const response = await poll(harness, "300009:service-events-secret-1234567890", 1000);
    assert.deepEqual(response.payload.result, numbered(expected, 1000), source);
  }
});

test("forum topic events survive the cloud fallback path and a replay", async (t) => {
  const token = "300004:topics-cloud-secret-1234567890";
  let localDown = false;
  const cloud = queue(numbered([message(1, supergroup, { text: "первое" }), ...topicEvents], 10));
  const harness = await startHarness(t, {
    captureBodies: true,
    env: {
      ENABLE_CLOUD_GETUPDATES_FALLBACK: "1",
      ENABLE_CLOUD_GETUPDATES_ON_LOCAL_EMPTY: "1",
      CLOUD_PENDING_FALLBACK_DELAY_MS: "0",
      LOCAL_GETUPDATES_MAX_ATTEMPTS: "1",
    },
    local: (request) => {
      if (request.method !== "getUpdates") return healthyGetMe(request);
      return localDown ? json(503, { ok: false }) : json(200, { ok: true, result: [] });
    },
    cloud: (request) => (request.method === "getUpdates"
      ? cloud.answer(request)
      : json(200, { ok: true, result: { pending_update_count: 1 } })),
  });
  const expected = numbered([message(1, supergroup, { text: "первое" }), ...topicEvents], 1000);
  assert.deepEqual((await poll(harness, token, 1000)).payload.result, expected);
  localDown = true;
  assert.deepEqual((await poll(harness, token, 1000)).payload.result, expected, "повтор без подтверждения");
  assert.deepEqual((await poll(harness, token, 1004)).payload.result, expected.slice(4), "частичное подтверждение");
  assert.deepEqual((await poll(harness, token, 1000 + expected.length)).payload.result, []);
  assert.equal(cloud.requests.at(-1).offset, 10 + expected.length);
  for (const body of cloud.requests) assert.deepEqual(body.allowed_updates, ALLOWED_UPDATES);
});

test("a poll without a timeout stays a short poll", async (t) => {
  const local = queue([]);
  const harness = await startHarness(t, {
    captureBodies: true,
    local: (request) => (request.method === "getUpdates" ? local.answer(request) : healthyGetMe(request)),
    cloud: () => json(500, { ok: false }),
  });
  await rawBotApiRequest(harness.proxyRoot, "300005:short-poll-secret-1234567890", "getUpdates", { offset: 1 });
  assert.deepEqual(local.requests, [{ offset: 1 }]);
});

const topicCalls = [supergroup.id, privateChat.id].flatMap((chatId) => [
  ["createForumTopic", { chat_id: chatId, name: "Новая 🚀", icon_color: 7322096 }, { message_thread_id: 77, name: "Новая 🚀" }],
  ["editForumTopic", { chat_id: chatId, message_thread_id: 77, name: "Имя", icon_custom_emoji_id: "" }, true],
]);

test("topic calls pass unchanged locally and through cloud when local is down", async (t) => {
  for (const localUp of [true, false]) {
    const answer = (request) => {
      const call = topicCalls.find(([method]) => method === request.method);
      return call && json(200, { ok: true, result: call[2] });
    };
    const harness = await startHarness(t, {
      captureBodies: true,
      local: (request) => (localUp ? answer(request) || healthyGetMe(request) : disconnect()),
      cloud: (request) => answer(request),
    });
    for (const [method, payload, result] of topicCalls) {
      const response = await rawBotApiRequest(harness.proxyRoot, "300006:topic-calls-secret-1234567890", method, payload);
      assert.deepEqual(response, { status: 200, payload: { ok: true, result } });
    }
    const used = (localUp ? harness.local : harness.cloud).requests.filter((request) => request.method !== "getMe");
    assert.deepEqual(
      used.map((request) => [request.method, request.body.toString()]),
      topicCalls.map(([method, payload]) => [method, JSON.stringify(payload)]),
    );
  }
});

test("a call that may already have been executed is not repeated through cloud", async (t) => {
  for (const [failure, status] of [
    [() => disconnect(), 502],
    [() => delayed(1000, json(200, { ok: true })), 502],
    [() => json(500, { ok: false, description: "Internal Server Error: restart" }), 500],
  ]) {
    const harness = await startHarness(t, {
      env: { UPSTREAM_TIMEOUT_MS: "150" },
      local: (request) => healthyGetMe(request) || failure(),
      cloud: () => json(200, { ok: true, result: true }),
    });
    const token = "300007:no-duplicates-secret-1234567890";
    for (const method of ["sendMessage", "createForumTopic", "sendRichMessage"]) {
      assert.equal((await rawBotApiRequest(harness.proxyRoot, token, method, { chat_id: 1 })).status, status, method);
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    assert.deepEqual(harness.cloud.requests, []);
    // Повтор правки ничего не дублирует, поэтому спасение через cloud остаётся.
    assert.equal((await rawBotApiRequest(harness.proxyRoot, token, "editMessageText", { chat_id: 1 })).status, 200);
  }
});

test("a send that never reached local is delivered through cloud once", async (t) => {
  const token = "300008:refused-connection-secret-1234567890";
  const harness = await startHarness(t, {
    env: { LOCAL_HEALTH_TTL_MS: "60000" },
    local: healthyGetMe,
    cloud: () => json(200, { ok: true, result: { message_id: 1 } }),
  });
  await rawBotApiRequest(harness.proxyRoot, token, "getMe", {});
  await harness.local.close();
  assert.equal((await rawBotApiRequest(harness.proxyRoot, token, "sendMessage", { chat_id: 1 })).status, 200);
  assert.equal(harness.cloud.requests.length, 1);
});

// Как настоящий Bot API: чужой секрет отклоняется, даже если ID бота верный.
const onlyFor = (token, answer) => (request) => (
  request.token === token ? answer(request) : json(401, { ok: false, error_code: 401, description: "Unauthorized" })
);

test("another secret with the same bot ID cannot read or drop saved cloud updates", async (t) => {
  const token = "300010:replay-owner-secret-1234567890";
  const stranger = "300010:replay-stranger-secret-1234567890";
  let localDown = false;
  const cloud = queue(numbered(topicEvents, 10));
  const harness = await startHarness(t, {
    captureBodies: true,
    env: {
      ENABLE_CLOUD_GETUPDATES_FALLBACK: "1",
      ENABLE_CLOUD_GETUPDATES_ON_LOCAL_EMPTY: "1",
      CLOUD_PENDING_FALLBACK_DELAY_MS: "0",
      LOCAL_GETUPDATES_MAX_ATTEMPTS: "1",
    },
    local: onlyFor(token, (request) => {
      if (request.method !== "getUpdates") return healthyGetMe(request);
      return localDown ? json(503, { ok: false }) : json(200, { ok: true, result: [] });
    }),
    cloud: onlyFor(token, (request) => (request.method === "getUpdates"
      ? cloud.answer(request)
      : json(200, { ok: true, result: { pending_update_count: 1 } }))),
  });
  const expected = numbered(topicEvents, 1000);
  assert.deepEqual((await poll(harness, token, 1000)).payload.result, expected);
  localDown = true;
  for (const offset of [0, 1000, 999999]) {
    const response = await poll(harness, stranger, offset);
    assert.equal(response.status, 401, `offset ${offset}`);
    assert.equal(response.payload.result, undefined);
  }
  assert.deepEqual((await poll(harness, token, 1000)).payload.result, expected, "пачка владельца на месте");
});

test("a replay respects the requested limit and keeps the rest", async (t) => {
  const token = "300012:replay-limit-secret-1234567890";
  const cloud = queue(numbered(topicEvents, 10));
  const harness = await startHarness(t, {
    captureBodies: true,
    env: {
      ENABLE_CLOUD_GETUPDATES_FALLBACK: "1",
      ENABLE_CLOUD_GETUPDATES_ON_LOCAL_EMPTY: "1",
      CLOUD_PENDING_FALLBACK_DELAY_MS: "0",
    },
    local: (request) => (request.method === "getUpdates" ? json(200, { ok: true, result: [] }) : healthyGetMe(request)),
    cloud: (request) => (request.method === "getUpdates"
      ? cloud.answer(request)
      : json(200, { ok: true, result: { pending_update_count: 1 } })),
  });
  const expected = numbered(topicEvents, 1000);
  assert.deepEqual((await poll(harness, token, 1000)).payload.result, expected);
  const limited = async (offset, limit) => (
    await rawBotApiRequest(harness.proxyRoot, token, "getUpdates", { offset, limit })
  ).payload.result;
  assert.deepEqual(await limited(1000, 2), expected.slice(0, 2));
  assert.deepEqual(await limited(1002, 3), expected.slice(2, 5));
  assert.deepEqual(await limited(1005, 100), expected.slice(5));
});
