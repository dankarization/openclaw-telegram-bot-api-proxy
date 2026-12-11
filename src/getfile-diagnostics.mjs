import { createHmac, randomBytes, randomUUID } from "node:crypto";

const processSalt = randomBytes(32);
const transientStatuses = new Set([502, 503, 504]);
const timeoutModes = new Set(["download-window", "fallback-window", "upstream-window"]);
const outcomes = new Set(["success", "http-error", "upstream-error", "client-abort"]);
const networkReasons = new Set([
  "ECONNREFUSED", "ECONNRESET", "EHOSTUNREACH", "ENETUNREACH", "ENOTFOUND",
  "ETIMEDOUT", "UND_ERR_SOCKET", "AbortError", "TimeoutError",
]);
const descriptions = [
  [/file is temporarily unavailable/iu, "file-temporarily-unavailable"],
  [/file is too big/iu, "file-too-big"],
  [/wrong file identifier|invalid file[_ ]id|file[_ ]id.*invalid/iu, "invalid-file-id"],
  [/file not found/iu, "file-not-found"],
  [/too many requests/iu, "rate-limited"],
  [/unauthorized/iu, "unauthorized"],
  [/internal server error/iu, "internal-server-error"],
];

export function isTransientGetFileStatus(status) {
  return transientStatuses.has(status);
}

function safeNumber(value) {
  return Number.isSafeInteger(value) && value >= 0 ? value : "unknown";
}

function safeStatus(value) {
  if (Number.isInteger(value) && value >= 100 && value <= 599) return value;
  return value === "client-closed" ? value : "unknown";
}

function safeReason(error) {
  for (let current = error, depth = 0; current && depth < 5; current = current.cause, depth += 1) {
    for (const value of [current.code, current.name]) {
      if (networkReasons.has(value)) return value;
    }
  }
  return "unknown";
}

function responseFields(upstream) {
  try {
    const payload = JSON.parse(upstream.body.toString("utf8"));
    const errorCode = Number.isSafeInteger(payload?.error_code) ? payload.error_code : "none";
    const description = typeof payload?.description === "string" ? payload.description : "";
    // Never print arbitrary upstream text: even error descriptions may echo a
    // credential, file_id or path. Log only fixed categories and numeric fields.
    const category = descriptions.find(([pattern]) => pattern.test(description))?.[1] ?? "unclassified";
    const retryAfter = payload?.parameters?.retry_after;
    const retryAfterSeconds = Number.isSafeInteger(retryAfter) && retryAfter >= 0 ? retryAfter : "none";
    return `telegramErrorCode=${errorCode} telegramError=${category} retryAfterSeconds=${retryAfterSeconds}`;
  } catch {
    return "telegramErrorCode=none telegramError=non-json retryAfterSeconds=none";
  }
}

export function createGetFileTrace({ token, log, now = Date.now, startedAt = now(), salt = processSalt, requestId = randomUUID() }) {
  const publicId = String(token || "").split(":", 1)[0];
  const botId = /^\d{1,15}$/u.test(publicId) ? publicId : "unknown";
  let fileHash = "unknown";
  let finished = false;
  const attempts = { local: 0, cloud: 0 };
  const fields = () => `requestId=${requestId} botId=${botId} fileHash=${fileHash}`;
  const emit = (event) => log(`method=getFile ${event} ${fields()}`);
  return {
    fields,
    start(fileId, policy) {
      if (fileId) fileHash = createHmac("sha256", salt).update(String(token || "")).update("\0").update(fileId).digest("hex").slice(0, 24);
      const source = ["local", "cloud"].includes(policy.source) ? policy.source : "unknown";
      const size = Number.isSafeInteger(policy.fileSize) && policy.fileSize >= 0 ? policy.fileSize : "unknown";
      emit(`action=request-start fileSource=${source} fileSize=${size} cloudFallback=${policy.allowed ? "allowed" : "blocked"}`);
    },
    async attempt({ target, signal, timeoutMs, timeoutMode }, run) {
      if (!Object.hasOwn(attempts, target)) throw new TypeError("Unsupported getFile trace target");
      const attempt = ++attempts[target];
      const start = now();
      emit(`target=${target} action=attempt-start attempt=${attempt} timeoutMs=${safeNumber(timeoutMs)} timeoutMode=${timeoutModes.has(timeoutMode) ? timeoutMode : "unknown"}`);
      try {
        const upstream = await run();
        const status = safeStatus(upstream.statusCode);
        emit(`target=${target} action=attempt-finish attempt=${attempt} outcome=${status === "unknown" ? "unknown" : status >= 400 ? "http-error" : "success"} status=${status} durationMs=${safeNumber(Math.max(0, now() - start))} ${responseFields(upstream)}`);
        return upstream;
      } catch (error) {
        emit(`target=${target} action=attempt-finish attempt=${attempt} outcome=${signal?.aborted ? "client-abort" : "upstream-error"} reason=${safeReason(error)} durationMs=${safeNumber(Math.max(0, now() - start))}`);
        throw error;
      }
    },
    finish(outcome, status) {
      if (finished) return;
      finished = true;
      emit(`action=request-finish outcome=${outcomes.has(outcome) ? outcome : "unknown"} status=${safeStatus(status)} localAttempts=${attempts.local} cloudAttempts=${attempts.cloud} durationMs=${safeNumber(Math.max(0, now() - startedAt))}`);
    },
  };
}
