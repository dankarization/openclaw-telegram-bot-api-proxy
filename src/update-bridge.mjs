import { createHash } from "node:crypto";
import fsModule from "node:fs";

import {
  botIdFromToken,
  exactSafeNonNegativeInteger,
  parseInteger,
  requestParam,
  withParams,
} from "./request-parsing.mjs";

// Содержимое от людей, которое OpenClaw пока не показывает: вместо него агент получит
// текстовую пометку. Служебные события (темы, участники, закрепления) текста не получают.
const UNREADABLE_CONTENT_FIELDS = [
  "checklist", "game", "giveaway", "giveaway_winners", "invoice", "paid_media", "story", "widget",
];

function parseSeed(value) {
  const seeds = new Map();
  for (const [index, entry] of value.split(",").entries()) {
    if (!value.trim()) break;
    const [botId, native, virtual, ...rest] = entry.trim().split(":").map(exactSafeNonNegativeInteger);
    if (!botId || native == null || virtual == null || rest.length > 0 || seeds.has(String(botId))) {
      throw new Error(`invalid LOCAL_UPDATE_STATE_SEED entry ${index + 1}`);
    }
    seeds.set(String(botId), { native, virtual, confirmed: native });
  }
  return seeds;
}

// OpenClaw слушает только message, поэтому business и guest сообщения дублируются в это поле.
function normalizeUpdate(update) {
  const message = update.message ?? update.business_message ?? update.guest_message;
  if (!message) return update;
  const unreadable = message.text || message.caption
    ? []
    : UNREADABLE_CONTENT_FIELDS.filter((field) => message[field]);
  if (unreadable.length > 0) {
    return { ...update, message: { ...message, text: `[Telegram content received: ${unreadable.join(", ")}]` } };
  }
  return message === update.message ? update : { ...update, message };
}

// Отпечаток полного токена: ID бота публичный и прав не даёт, а сам секрет здесь не храним.
function tokenDigest(token) {
  return createHash("sha256").update(token).digest("hex");
}

/**
 * Local и cloud нумеруют updates независимо, а клиент видит одну растущую нумерацию.
 * Для каждой стороны хранится пара native ↔ virtual: последний выданный ID в обеих шкалах.
 */
export class UpdateBridge {
  #local;
  #cloud = new Map();
  // Последняя пачка из cloud, пока клиент её не подтвердил.
  #unconfirmedCloud = new Map();
  #seenKinds = new Set();
  #options;

  constructor({
    seed = "", offsetDir = "telegram", maxAgeMs = 6 * 60 * 60 * 1000, skewMin = 1_000_000,
    log = () => {}, now = Date.now, fs = fsModule,
  } = {}) {
    this.#local = parseSeed(seed);
    this.#options = { offsetDir, maxAgeMs, skewMin, log, now, fs };
    this.seedCount = this.#local.size;
  }

  // Возвращает тот же массив, если менять было нечего.
  normalize(updates, source) {
    const normalized = updates.map(normalizeUpdate);
    for (const update of normalized) this.#logNewKinds(update, source);
    return normalized.some((update, index) => update !== updates[index]) ? normalized : updates;
  }

  // Каждый тип update и поле сообщения пишутся в журнал один раз, без содержимого.
  #logNewKinds(update, source) {
    const kinds = [...Object.keys(update), ...Object.keys(update.message ?? {}).map((field) => `message.${field}`)];
    const fresh = kinds.filter((kind) => !this.#seenKinds.has(kind));
    if (fresh.length === 0) return;
    for (const kind of fresh) this.#seenKinds.add(kind);
    this.#options.log(`method=getUpdates action=inbound-update-shape source=${source} new=${fresh.join(",")}`);
  }

  #isFresh(update) {
    const reaction = update.message_reaction ?? update.message_reaction_count;
    const date = reaction ? reaction.date : update.message?.date
      ?? update.edited_message?.edit_date
      ?? update.channel_post?.date
      ?? update.edited_channel_post?.edit_date
      ?? update.my_chat_member?.date
      ?? update.chat_member?.date
      ?? update.chat_join_request?.date;
    // У callback и многих других updates даты нет, их не отбрасываем; у реакций она обязательна.
    if (!Number.isSafeInteger(date)) return !reaction;
    return this.#options.now() - date * 1000 <= this.#options.maxAgeMs;
  }

  // Старые версии OpenClaw хранили подтверждённый offset в файлах.
  #persistedFloor(botId) {
    const { fs, offsetDir } = this.#options;
    try {
      const floors = fs.readdirSync(offsetDir)
        .filter((name) => /^update-offset-.+\.json$/u.test(name))
        .map((name) => JSON.parse(fs.readFileSync(`${offsetDir}/${name}`, "utf8")))
        .filter((state) => String(state?.botId) === botId)
        .map((state) => parseInteger(state.lastUpdateId) ?? -Infinity);
      return Math.max(...floors);
    } catch {
      return -Infinity;
    }
  }

  #requestedOffset(req, body) {
    return parseInteger(requestParam(req, body, "offset"));
  }

  #floor(req, token, body) {
    const offset = this.#requestedOffset(req, body);
    const floor = Math.max(offset == null ? -Infinity : offset - 1, this.#persistedFloor(botIdFromToken(token)));
    return Number.isFinite(floor) ? floor : null;
  }

  localRequest(req, token, body) {
    const state = this.#local.get(botIdFromToken(token));
    if (!state) return { req, body };
    const requested = this.#requestedOffset(req, body);
    // Подтверждает только клиент: повтор старого offset снова запросит ту же пачку.
    const offset = Math.max(
      state.confirmed + 1,
      requested == null ? 0 : state.native + (requested - state.virtual),
    );
    state.confirmed = Math.min(state.native, offset - 1);
    return withParams(req, body, { offset });
  }

  /** ackOffset — до какого native ID local должен забыть отброшенные updates. */
  acceptLocal(req, token, body, updates) {
    const botId = botIdFromToken(token);
    const state = this.#local.get(botId);
    const floor = state ? state.confirmed : this.#floor(req, token, body);
    if (floor == null) return { updates, dropped: 0 };

    const kept = updates.filter((update) => update.update_id > floor);
    const dropped = updates.length - kept.length;
    const droppedMax = dropped === 0 ? null
      : Math.max(...updates.filter((update) => update.update_id <= floor).map((update) => update.update_id));
    const answer = { updates: kept, dropped, ackOffset: droppedMax == null ? undefined : droppedMax + 1 };

    if (state) {
      const { native, virtual } = state;
      answer.updates = kept.map((update) => ({ ...update, update_id: virtual + (update.update_id - native) }));
      const last = kept.at(-1)?.update_id ?? native;
      if (last > native) {
        state.native = last;
        state.virtual = virtual + (last - native);
        const cloud = this.#cloud.get(botId);
        if (cloud) cloud.virtual = Math.max(cloud.virtual, state.virtual);
      }
      return answer;
    }
    if (dropped === 0) return { updates, dropped };
    // Свежие updates намного ниже offset клиента: local считает ID в другой шкале.
    if (kept.length === 0 && floor - droppedMax >= this.#options.skewMin && updates.some((update) => this.#isFresh(update))) {
      this.#local.set(botId, { native: droppedMax, virtual: floor, confirmed: droppedMax });
      this.#options.log(`method=getUpdates target=local action=bridge-local-update-ids localFloor=${droppedMax} virtualFloor=${floor}`);
    }
    return answer;
  }

  // Без известной позиции в очереди cloud возвращает null; offset 0 допустим только явно.
  cloudRequest(req, token, body, { fromStart = false } = {}) {
    const state = this.#cloud.get(botIdFromToken(token));
    if (!state) return fromStart ? withParams(req, body, { offset: 0 }) : null;
    const requested = this.#requestedOffset(req, body);
    return withParams(req, body, { offset: state.native + Math.max(1, (requested ?? 0) - state.virtual) });
  }

  acceptCloud(req, token, body, updates) {
    const botId = botIdFromToken(token);
    if (updates.length === 0) return updates;
    const freshUpdates = updates.filter((update) => this.#isFresh(update));
    const firstId = (freshUpdates[0] ?? updates[0]).update_id;
    const { native, virtual } = this.#cloud.get(botId)
      ?? { native: firstId - 1, virtual: this.#floor(req, token, body) ?? firstId - 1 };
    const result = freshUpdates
      .filter((update) => update.update_id > native)
      .map((update) => ({ ...update, update_id: virtual + (update.update_id - native) }));
    const last = result.at(-1)?.update_id ?? virtual;
    this.#cloud.set(botId, { native: Math.max(native, updates.at(-1).update_id), virtual: last });
    // Иначе local выдал бы те же ID или счёл свои updates уже подтверждёнными.
    const local = this.#local.get(botId);
    if (local) local.virtual = Math.max(local.virtual, last);
    this.#unconfirmedCloud.set(botId, { owner: tokenDigest(token), updates: result });
    return result;
  }

  // Позиция в cloud сдвигается сразу после ответа, поэтому потерянный ответ повторяем сами.
  replayCloud(req, token, body) {
    const botId = botIdFromToken(token);
    const saved = this.#unconfirmedCloud.get(botId);
    // Повтор уходит без обращения к Telegram, поэтому токен сверяем сами. Чужой запрос идёт
    // дальше обычным путём, получает отказ от Telegram и не трогает сохранённую пачку.
    if (saved?.owner !== tokenDigest(token)) return [];
    const offset = this.#requestedOffset(req, body) ?? 0;
    const updates = saved.updates.filter((update) => update.update_id >= offset);
    if (updates.length === 0) this.#unconfirmedCloud.delete(botId);
    // Telegram этот запрос не увидит, поэтому limit соблюдаем сами; остаток ждёт следующего запроса.
    const limit = parseInteger(requestParam(req, body, "limit"));
    return limit > 0 ? updates.slice(0, limit) : updates;
  }
}
