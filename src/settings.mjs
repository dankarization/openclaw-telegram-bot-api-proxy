// Неверное число останавливает запуск: иначе опечатка молча даёт, например, таймаут в 1 мс.
function integer(name, fallback, min = 0) {
  const raw = String(process.env[name] ?? "").trim();
  if (!raw) return fallback;
  const value = Number(raw);
  if (!Number.isSafeInteger(value) || value < min) throw new Error(`Invalid ${name}`);
  return value;
}

function flag(name, fallback) {
  const raw = String(process.env[name] ?? "").trim();
  return raw ? /^(1|true|yes|on)$/iu.test(raw) : fallback;
}

function apiRoot(name, fallback) {
  const raw = process.env[name] || fallback;
  if (!/^https?:$/u.test(URL.parse(raw)?.protocol ?? "")) throw new Error(`Invalid ${name}`);
  return raw.replace(/\/+$/u, "");
}

const localPollSeconds = integer("LOCAL_GETUPDATES_TIMEOUT_SECONDS", 10);

export const settings = Object.freeze({
  listenHost: process.env.LISTEN_HOST || "127.0.0.1",
  listenPort: integer("PORT", 8082, 1),
  localRoot: apiRoot("LOCAL_API_ROOT", "http://127.0.0.1:8081"),
  cloudRoot: apiRoot("CLOUD_API_ROOT", "https://api.telegram.org"),
  cloudFallback: flag("ENABLE_CLOUD_FALLBACK", false),
  cloudPollFallback: flag("ENABLE_CLOUD_GETUPDATES_FALLBACK", true),
  // Забирать очередь cloud, когда local здоров, но пуст.
  cloudPollOnLocalEmpty: flag("ENABLE_CLOUD_GETUPDATES_ON_LOCAL_EMPTY", false),

  // Запросы до этого размера читаются в память, чтобы их можно было повторить.
  bufferLimitBytes: integer("BUFFER_LIMIT_BYTES", 8 * 1024 * 1024),
  upstreamTimeoutMs: integer("UPSTREAM_TIMEOUT_MS", 130_000, 1),
  healthTtlMs: integer("LOCAL_HEALTH_TTL_MS", 5000),
  unhealthyCooldownMs: integer("LOCAL_UNHEALTHY_COOLDOWN_MS", 5000),
  healthTimeoutMs: integer("LOCAL_HEALTH_TIMEOUT_MS", 2000, 1),

  localPollSeconds,
  localPollAttempts: integer("LOCAL_GETUPDATES_MAX_ATTEMPTS", 4, 1),
  localPollRetryMs: integer("LOCAL_GETUPDATES_RETRY_BASE_MS", 300),
  localPollTimeoutMs: integer("LOCAL_GETUPDATES_UPSTREAM_TIMEOUT_MS", Math.max(5000, (localPollSeconds + 5) * 1000), 1),
  maxQueuedPolls: integer("MAX_QUEUED_GETUPDATES_PER_BOT", 4),
  pollBodyTimeoutMs: integer("GETUPDATES_BODY_READ_TIMEOUT_MS", 5000, 1),
  cloudPendingProbeTtlMs: integer("CLOUD_PENDING_PROBE_TTL_MS", 5000),
  cloudPendingDelayMs: integer("CLOUD_PENDING_FALLBACK_DELAY_MS", 60_000),
  cloudUpdateMaxAgeMs: integer("CLOUD_FRESH_UPDATE_MAX_AGE_MS", 6 * 60 * 60 * 1000),
  // С такой разницы offset клиента и local ID считаются разными нумерациями.
  virtualOffsetSkewMin: integer("LOCAL_VIRTUAL_OFFSET_SKEW_MIN", 1_000_000, 1),
  // botId:localFloor:virtualFloor через запятую: связь нумераций после перезапуска.
  updateStateSeed: process.env.LOCAL_UPDATE_STATE_SEED || "",
  offsetDir: process.env.TELEGRAM_OFFSET_DIR || "telegram",

  getFileAttempts: integer("LOCAL_GETFILE_MAX_ATTEMPTS", 3, 1),
  getFileRetryMs: integer("LOCAL_GETFILE_RETRY_BASE_MS", 250),
  getFileTimeoutMs: integer("LOCAL_GETFILE_UPSTREAM_TIMEOUT_MS", 15_000, 1),
  // Общее окно всех попыток для файла, который нельзя взять из cloud.
  getFileWindowMs: integer("LOCAL_GETFILE_DOWNLOAD_TIMEOUT_MS", 2 * 60 * 60 * 1000, 1),
  cloudFileMaxBytes: integer("CLOUD_FILE_FALLBACK_MAX_BYTES", 20 * 1024 * 1024),
  fileInfoTtlMs: integer("FILE_INFO_CACHE_TTL_MS", 5 * 60 * 1000),
  fileUpdateInfoTtlMs: integer("FILE_UPDATE_INFO_CACHE_TTL_MS", 30 * 60 * 1000),
  // Путь внутри контейнера local API и тот же каталог на хосте.
  filePathFrom: process.env.LOCAL_FILE_PATH_REWRITE_FROM || "",
  filePathTo: process.env.LOCAL_FILE_PATH_REWRITE_TO || "",
});
