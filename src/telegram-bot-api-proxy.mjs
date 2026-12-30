#!/usr/bin/env node
import http from "node:http";
import { setTimeout as sleep } from "node:timers/promises";

import { cloudPolicy, isRepeatable, retryInCloudAfterStatus } from "./fallback-policy.mjs";
import { FileRouter } from "./file-routing.mjs";
import { createGetFileTrace, isTransientGetFileStatus } from "./getfile-diagnostics.mjs";
import { LocalFileDownloads } from "./local-file-downloads.mjs";
import { LocalHealth } from "./local-health.mjs";
import { errorFields, log, logError } from "./operational-log.mjs";
import { PerBotPollCoordinator } from "./per-bot-poll-coordinator.mjs";
import {
  botIdFromToken,
  canBufferRequest,
  capPollTimeout,
  copyHeaders,
  isMultipartUploadRequest,
  parseInteger,
  parseRoute,
  requestParam,
  withParams,
} from "./request-parsing.mjs";
import { settings } from "./settings.mjs";
import { UpdateBridge } from "./update-bridge.mjs";
import { forwardBuffered, forwardStreaming } from "./upstream-client.mjs";

const { localRoot, cloudRoot } = settings;
const EMPTY = Buffer.alloc(0);
const pollCoordinator = new PerBotPollCoordinator(settings.maxQueuedPolls);
const updateBridge = new UpdateBridge({
  seed: settings.updateStateSeed,
  offsetDir: settings.offsetDir,
  maxAgeMs: settings.cloudUpdateMaxAgeMs,
  skewMin: settings.virtualOffsetSkewMin,
  log,
});
const fileRouter = new FileRouter({
  maxCloudBytes: settings.cloudFileMaxBytes,
  pathTtlMs: settings.fileInfoTtlMs,
  fileIdTtlMs: settings.fileUpdateInfoTtlMs,
  pathFrom: settings.filePathFrom,
  pathTo: settings.filePathTo,
});
const localFileDownloads = new LocalFileDownloads({ root: settings.filePathTo, ttlMs: settings.fileInfoTtlMs });
const localHealth = new LocalHealth({
  probe: (token) => forwardBuffered(apiGet(token, "getMe"), localRoot, EMPTY, { timeoutMs: settings.healthTimeoutMs }),
  ttlMs: settings.healthTtlMs,
  cooldownMs: settings.unhealthyCooldownMs,
});
const cloudPendingByBot = new Map();
const activeStreams = { upload: 0, download: 0, passthrough: 0 };

function apiGet(token, method) {
  return { method: "GET", headers: {}, url: `/bot${token}/${method}` };
}

function readBody(req, timeoutMs) {
  const reading = (async () => {
    const chunks = [];
    let size = 0;
    for await (const chunk of req) {
      size += chunk.length;
      if (size > settings.bufferLimitBytes) throw new Error("request body exceeds proxy buffer limit");
      chunks.push(chunk);
    }
    return Buffer.concat(chunks);
  })();
  if (!timeoutMs) return reading;
  let timer;
  const timeout = new Promise((_, reject) => {
    timer = setTimeout(() => reject(Object.assign(new Error("request body timed out"), { code: "BODY_READ_TIMEOUT" })), timeoutMs);
  });
  return Promise.race([reading, timeout]).finally(() => clearTimeout(timer));
}

function respond(res, { statusCode, headers, body }) {
  res.writeHead(statusCode, { ...copyHeaders(headers), "content-length": String(body.length) });
  res.end(body);
}

function respondJson(res, statusCode, payload, headers = {}) {
  respond(res, { statusCode, headers: { ...headers, "content-type": "application/json" }, body: Buffer.from(JSON.stringify(payload)) });
}

function respondError(res, statusCode, description, headers) {
  respondJson(res, statusCode, { ok: false, error_code: statusCode, description }, headers);
}

function parseSuccess({ statusCode, body }) {
  if (statusCode !== 200) return null;
  try {
    const payload = JSON.parse(body);
    return payload?.ok ? payload : null;
  } catch {
    return null;
  }
}

// Соединение не установлено, значит local точно не выполнил запрос.
function neverReachedLocal(error) {
  return ["connect", "getaddrinfo"].includes(error.syscall) || error instanceof AggregateError;
}

// Возвращает { upstream } или { error }, если все попытки закончились сбоем сети.
async function callLocal({ method, signal }, call, { attempts = 1, retryMs = 0, retryStatus, deadline = Infinity, note = "" } = {}) {
  for (let attempt = 1; ; attempt += 1) {
    const outcome = { attempt };
    try {
      outcome.upstream = await call();
      if (outcome.upstream.statusCode < 500) localHealth.markUp();
    } catch (error) {
      if (signal.aborted) throw error;
      outcome.error = error;
    }
    const { error, upstream } = outcome;
    const waitMs = retryMs * 2 ** (attempt - 1);
    if (attempt >= attempts || !(error || retryStatus(upstream.statusCode)) || Date.now() + waitMs >= deadline) {
      if (error) localHealth.markDown(error);
      return outcome;
    }
    log(`method=${method} target=local action=retry attempt=${attempt}${note} ${error ? errorFields(error) : `status=${upstream.statusCode}`} waitMs=${waitMs}`);
    await sleep(waitMs, undefined, { signal });
  }
}

async function handleMethod(ctx) {
  const { req, res, method, token, signal, finish } = ctx;
  const body = await readBody(req);
  const policy = cloudPolicy(method, req, settings);
  const request = { signal, timeoutMs: settings.upstreamTimeoutMs };
  let reason = "local-unhealthy";
  if (!policy.allowed || await localHealth.isUp(token)) {
    const { upstream, error } = await callLocal(ctx, () => forwardBuffered(req, localRoot, body, request));
    if (upstream && !(policy.allowed && retryInCloudAfterStatus(method, upstream.statusCode))) {
      respond(res, upstream);
      finish(`target=local status=${upstream.statusCode}`);
      return;
    }
    const mayBeExecuted = error && !isRepeatable(method) && !neverReachedLocal(error);
    if (error && (!policy.allowed || mayBeExecuted)) {
      finish(`target=local action=fallback-blocked fallbackReason=${mayBeExecuted ? "may-be-executed" : policy.reason}`);
      throw error;
    }
    reason = error ? `local-unavailable ${errorFields(error)}` : `local-${upstream.statusCode}`;
  }
  const cloud = await forwardBuffered(req, cloudRoot, body, request);
  respond(res, cloud);
  finish(`target=cloud status=${cloud.statusCode} fallbackReason=${reason}`);
}

async function handleGetFile(ctx) {
  const { req, res, method, token, signal, finish, trace } = ctx;
  const body = await readBody(req);
  const fileId = requestParam(req, body, "file_id");
  let policy = cloudPolicy(method, req, settings);
  if (policy.allowed) policy = fileRouter.getFilePolicy(token, fileId);
  trace.start(fileId, policy);

  // Если cloud запрещён, local получает всё окно: большой файл может скачиваться долго.
  const timeoutMode = policy.allowed ? "fallback-window" : "download-window";
  const deadline = policy.allowed ? Infinity : Date.now() + settings.getFileWindowMs;
  const { upstream: local, error, attempt } = await callLocal(ctx, () => {
    const timeoutMs = policy.allowed ? settings.getFileTimeoutMs : Math.max(1, deadline - Date.now());
    return trace.attempt({ target: "local", signal, timeoutMs, timeoutMode }, () => (
      forwardBuffered(req, localRoot, body, { signal, timeoutMs })
    ));
  }, {
    attempts: settings.getFileAttempts,
    retryMs: settings.getFileRetryMs,
    retryStatus: isTransientGetFileStatus,
    deadline,
    note: ` timeoutMode=${timeoutMode}`,
  });

  const status = local?.statusCode;
  const failed = error || status >= 500 || status === 400;
  if (policy.allowed && (failed || status === 401 || status === 404)) {
    const timeoutMs = settings.upstreamTimeoutMs;
    const cloud = await trace.attempt({ target: "cloud", signal, timeoutMs, timeoutMode: "upstream-window" }, () => (
      forwardBuffered(req, cloudRoot, body, { signal, timeoutMs })
    ));
    const payload = parseSuccess(cloud);
    if (payload?.result?.file_path) fileRouter.observeGetFile(token, payload.result, "cloud");
    respond(res, cloud);
    finish(`target=cloud status=${cloud.statusCode} fallbackReason=${error ? "local-unavailable" : `local-${status}`} attempts=${attempt}`);
    return;
  }
  if (failed) {
    respondError(res, 503, `Telegram Bot API proxy: local getFile unavailable; cloud fallback blocked (${policy.reason})`);
    finish(`target=local action=fallback-blocked fallbackReason=${policy.reason} localStatus=${status ?? "network-error"} status=503 attempts=${attempt}`);
    return;
  }

  const payload = parseSuccess(local);
  let answer = local;
  if (payload?.result?.file_path) {
    const filePath = fileRouter.observeGetFile(token, payload.result, "local");
    if (filePath !== payload.result.file_path) {
      answer = { ...local, body: Buffer.from(JSON.stringify({ ...payload, result: { ...payload.result, file_path: filePath } })) };
    }
  }
  localFileDownloads.observe(token, answer);
  respond(res, answer);
  finish(`target=local status=${status} timeoutMode=${timeoutMode} attempts=${attempt}`);
}

// Без этого запроса local отдавал бы отброшенные updates снова и снова.
async function acknowledgeDropped(req, body, offset, signal) {
  const ack = withParams(req, body, { offset, timeout: 0 });
  try {
    await forwardBuffered(ack.req, localRoot, ack.body, { signal, timeoutMs: settings.localPollTimeoutMs });
    log(`method=getUpdates target=local action=ack-dropped offset=${offset}`);
  } catch (error) {
    logError(`method=getUpdates target=local action=ack-dropped ${errorFields(error)}`);
  }
}

// Сколько миллисекунд в cloud уже ждут updates; null, если очередь пуста.
async function cloudPendingAge(token, signal) {
  const botId = botIdFromToken(token);
  let state = cloudPendingByBot.get(botId);
  if (!state || Date.now() - state.checkedAt >= settings.cloudPendingProbeTtlMs) {
    const info = await forwardBuffered(apiGet(token, "getWebhookInfo"), cloudRoot, EMPTY, { signal, timeoutMs: settings.upstreamTimeoutMs });
    const pending = parseSuccess(info)?.result?.pending_update_count > 0;
    state = { checkedAt: Date.now(), since: pending ? state?.since ?? Date.now() : null };
    cloudPendingByBot.set(botId, state);
  }
  return state.since == null ? null : Date.now() - state.since;
}

async function pollCloud({ res, token, signal, finish }, client, cloud, reason) {
  const upstream = await forwardBuffered(cloud.req, cloudRoot, cloud.body, { signal, timeoutMs: settings.upstreamTimeoutMs });
  const payload = parseSuccess(upstream);
  if (Array.isArray(payload?.result)) {
    const updates = updateBridge.acceptCloud(client.req, token, client.body, updateBridge.normalize(payload.result, "cloud"));
    fileRouter.observeUpdates(token, updates, "cloud");
    respondJson(res, 200, { ...payload, result: updates });
  } else {
    respond(res, upstream);
  }
  finish(`target=cloud status=${upstream.statusCode} fallbackReason=${reason}`);
}

async function handleGetUpdates(ctx, body) {
  const { req, res, method, token, signal, finish } = ctx;
  const replay = updateBridge.replayCloud(req, token, body);
  if (replay.length > 0) {
    respondJson(res, 200, { ok: true, result: replay });
    finish("target=cloud action=replay-unconfirmed");
    return;
  }
  const policy = cloudPolicy(method, req, settings);
  const client = capPollTimeout(req, body, settings.localPollSeconds);
  const poll = updateBridge.localRequest(client.req, token, client.body);
  const { upstream: local, error, attempt } = await callLocal(ctx, () => (
    forwardBuffered(poll.req, localRoot, poll.body, { signal, timeoutMs: settings.localPollTimeoutMs })
  ), {
    attempts: settings.localPollAttempts,
    retryMs: settings.localPollRetryMs,
    retryStatus: (status) => status >= 500,
  });

  if (error || local.statusCode >= 500) {
    const reason = error ? `local-unavailable ${errorFields(error)}` : `local-5xx status=${local.statusCode}`;
    const cloud = policy.allowed ? updateBridge.cloudRequest(client.req, token, client.body) : null;
    if (cloud) return pollCloud(ctx, client, cloud, reason);
    finish(`target=local action=fallback-blocked fallbackReason=${policy.allowed ? "cloud-cursor-uninitialized" : policy.reason} reason=${reason}`);
    if (error) throw error;
    return respond(res, local);
  }

  const payload = parseSuccess(local);
  if (!Array.isArray(payload?.result)) {
    respond(res, local);
    return finish(`target=local status=${local.statusCode}`);
  }
  const { updates, dropped, ackOffset } = updateBridge.acceptLocal(
    poll.req, token, poll.body, updateBridge.normalize(payload.result, "local"),
  );
  if (dropped > 0) {
    log(`method=getUpdates target=local action=dropped-local-update dropped=${dropped}`);
    await acknowledgeDropped(poll.req, poll.body, ackOffset, signal);
  }
  if (payload.result.length === 0 && policy.allowed && settings.cloudPollOnLocalEmpty) {
    const pendingAge = await cloudPendingAge(token, signal).catch((probeError) => {
      log(`method=getWebhookInfo target=cloud action=cloud-pending-probe-failed ${errorFields(probeError)}`);
      return null;
    });
    if (pendingAge != null && pendingAge >= settings.cloudPendingDelayMs) {
      const cloud = updateBridge.cloudRequest(client.req, token, client.body, { fromStart: true });
      return pollCloud(ctx, client, cloud, "local-empty-pending-rescue");
    }
  }
  fileRouter.observeUpdates(token, updates, "local");
  // Неизменённый ответ уходит теми же байтами.
  if (updates === payload.result) respond(res, local);
  else respondJson(res, 200, { ...payload, result: updates }, local.headers);
  finish(`target=local status=200 updates=${updates.length} attempts=${attempt}${poll.req !== client.req ? " translatedOffset=yes" : ""}`);
}

async function handleStreaming(ctx) {
  const { req, res, method, token, filePath, signal, finish } = ctx;
  const kind = isMultipartUploadRequest(req) ? "upload" : method === "file" ? "download" : "passthrough";
  let target = "local";
  if (method === "file") {
    // Абсолютный путь — файл local API на этом диске.
    if (filePath.startsWith("/")) target = "local-file";
    else if (settings.cloudFallback && fileRouter.downloadPolicy(token, filePath).allowed) target = "cloud";
  } else if (cloudPolicy(method, req, settings).allowed && !await localHealth.isUp(token)) {
    target = "cloud";
  }
  activeStreams[kind] += 1;
  try {
    const status = target === "local-file"
      ? (await localFileDownloads.serve(req, res, token, filePath, {
        signal, timeoutMs: settings.getFileWindowMs, idleTimeoutMs: settings.upstreamTimeoutMs,
      })).statusCode
      : await forwardStreaming(req, res, target === "cloud" ? cloudRoot : localRoot, { signal, timeoutMs: settings.upstreamTimeoutMs });
    const { upload, download, passthrough } = activeStreams;
    finish(`target=${target} stream=${kind} status=${status} activeStreaming=${upload + download + passthrough} activeStreamingUploads=${upload} activeStreamingDownloads=${download} activeStreamingPassthrough=${passthrough}`);
  } catch (error) {
    if (target === "local" && !signal.aborted) localHealth.markDown(error);
    throw error;
  } finally {
    activeStreams[kind] -= 1;
  }
}

function dispatch(ctx) {
  const { req, method, token, clientSignal } = ctx;
  if (method === "getUpdates") {
    return pollCoordinator.run(
      botIdFromToken(token),
      () => readBody(req, settings.pollBodyTimeoutMs),
      (body, signal) => handleGetUpdates({ ...ctx, signal }, body),
      clientSignal,
    );
  }
  if (!canBufferRequest(req, method, settings.bufferLimitBytes)) return handleStreaming(ctx);
  return method === "getFile" ? handleGetFile(ctx) : handleMethod(ctx);
}

function respondFailure({ req, res, method }, error) {
  logError(`method=${method} ${errorFields(error)}`);
  if (res.headersSent || res.destroyed) return res.destroy(error);
  if (error.code === "POLL_QUEUE_FULL") {
    req.resume();
    log("method=getUpdates action=poll-queue-rejected status=429");
    return respondError(res, 429, "Too many concurrent getUpdates requests for this bot", { "retry-after": "1" });
  }
  if (error.code === "BODY_READ_TIMEOUT") {
    log(`method=getUpdates action=body-read-timeout status=408 timeoutMs=${settings.pollBodyTimeoutMs}`);
    res.shouldKeepAlive = false;
    res.once("finish", () => req.destroy());
    return respondError(res, 408, "getUpdates request body timed out");
  }
  return respondError(res, 502, "Telegram Bot API proxy upstream failure");
}

const server = http.createServer(async (req, res) => {
  const startedAt = Date.now();
  const route = parseRoute(req.url);
  if (route.error) return respondError(res, 400, route.error);

  const client = new AbortController();
  res.once("close", () => {
    if (!res.writableEnded) client.abort(new Error("downstream client disconnected"));
  });
  const ctx = {
    ...route,
    req,
    res,
    signal: client.signal,
    clientSignal: client.signal,
    trace: route.method === "getFile" ? createGetFileTrace({ token: route.token, log, startedAt }) : null,
    finish: (fields) => log(`method=${route.method} ${fields} ms=${Date.now() - startedAt}`),
  };
  let outcome;
  try {
    await dispatch(ctx);
    outcome = res.statusCode >= 400 ? "http-error" : "success";
  } catch (error) {
    outcome = "upstream-error";
    if (client.signal.aborted) ctx.finish("action=client-abort");
    else respondFailure(ctx, error);
  }
  if (client.signal.aborted) ctx.trace?.finish("client-abort", "client-closed");
  else ctx.trace?.finish(outcome, res.statusCode);
});

server.listen(settings.listenPort, settings.listenHost, () => {
  const { listenHost, listenPort, updateStateSeed, filePathFrom, filePathTo, offsetDir, ...shown } = settings;
  log(`listening=${listenHost}:${listenPort} localUpdateStateSeeds=${updateBridge.seedCount} settings=${JSON.stringify(shown)}`);
});

process.on("SIGTERM", () => {
  pollCoordinator.close(new Error("proxy is shutting down"));
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 5000).unref();
});
