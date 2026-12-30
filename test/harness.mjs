import assert from "node:assert/strict";
import { once } from "node:events";
import http from "node:http";
import net from "node:net";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const PROXY_ENTRYPOINT = new URL("../src/telegram-bot-api-proxy.mjs", import.meta.url);
export const CLOUD_FILE_LIMIT = 20 * 1024 * 1024;

export function json(status, value) {
  return { status, body: JSON.stringify(value), contentType: "application/json" };
}

export function text(status, value) {
  return { status, body: value, contentType: "application/octet-stream" };
}

export function disconnect() {
  return { disconnect: true };
}

export function delayed(delayMs, response) {
  return { delayMs, response };
}

function parseUpstreamRequest(req) {
  const url = new URL(req.url || "/", "http://upstream.test");
  const apiMatch = url.pathname.match(/^\/bot([^/]+)\/([^/]+)$/u);
  if (apiMatch) {
    return {
      kind: "api",
      token: apiMatch[1],
      method: apiMatch[2],
      fileId: url.searchParams.get("file_id"),
      offset: url.searchParams.get("offset"),
      pathname: url.pathname,
    };
  }
  const fileMatch = url.pathname.match(/^\/file\/bot([^/]+)\/(.*)$/u);
  if (fileMatch) {
    return {
      kind: "file",
      token: fileMatch[1],
      filePath: decodeURIComponent(fileMatch[2]),
      pathname: url.pathname,
    };
  }
  return { kind: "unknown", pathname: url.pathname };
}

async function startUpstream(target, handler, options = {}) {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    const clientController = new AbortController();
    req.once("aborted", () => clientController.abort());
    const request = {
      target,
      ...parseUpstreamRequest(req),
      clientSignal: clientController.signal,
    };
    if (options.captureBodies) {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      request.body = Buffer.concat(chunks);
    }
    requests.push(request);
    let response;
    try {
      response = await handler(request);
    } catch (error) {
      response = json(500, { ok: false, description: error.message });
    }
    if (response?.disconnect) {
      res.destroy();
      return;
    }
    if (response?.stream) return response.stream(req, res);
    if (response?.delayMs != null) {
      await new Promise((resolve) => setTimeout(resolve, response.delayMs));
      response = response.response;
    }
    response ||= json(404, { ok: false, description: `${target} route not mocked` });
    res.writeHead(response.status, {
      "content-type": response.contentType,
      "content-length": Buffer.byteLength(response.body),
    });
    res.end(response.body);
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  return {
    requests,
    root: `http://127.0.0.1:${address.port}`,
    async close() {
      if (!server.listening) return;
      server.closeAllConnections();
      server.close();
      await once(server, "close");
    },
  };
}

async function reservePort() {
  const server = net.createServer();
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");
  const { port } = address;
  server.close();
  await once(server, "close");
  return port;
}

async function waitForReady(child, output, expected) {
  const deadline = Date.now() + 5000;
  while (!output.value.includes(expected)) {
    if (child.exitCode != null) {
      throw new Error(`proxy exited before startup (${child.exitCode}):\n${output.value}`);
    }
    if (Date.now() >= deadline) throw new Error(`proxy startup timed out:\n${output.value}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

export async function waitForOutput(output, expected) {
  const deadline = Date.now() + 1000;
  while (!output.value.includes(expected)) {
    if (Date.now() >= deadline) throw new Error(`proxy log timed out waiting for ${expected}:\n${output.value}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

export async function runProxyWithInvalidSeed(seed) {
  const port = await reservePort();
  const output = { value: "" };
  const child = spawn(process.execPath, [fileURLToPath(PROXY_ENTRYPOINT)], {
    env: {
      ...process.env,
      LISTEN_HOST: "127.0.0.1",
      PORT: String(port),
      LOCAL_UPDATE_STATE_SEED: seed,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { output.value += chunk; });
  child.stderr.on("data", (chunk) => { output.value += chunk; });
  const timeout = setTimeout(() => child.kill("SIGTERM"), 2000);
  timeout.unref?.();
  const [code, signal] = await once(child, "exit");
  clearTimeout(timeout);
  return { code, signal, output: output.value };
}

export async function startHarness(t, options) {
  const upstreamOptions = { captureBodies: options.captureBodies === true };
  const local = await startUpstream("local", options.local, upstreamOptions);
  const cloud = await startUpstream("cloud", options.cloud, upstreamOptions);
  const port = await reservePort();
  const output = { value: "" };
  const child = spawn(process.execPath, [fileURLToPath(PROXY_ENTRYPOINT)], {
    env: {
      ...process.env,
      LISTEN_HOST: "127.0.0.1",
      PORT: String(port),
      LOCAL_API_ROOT: local.root,
      CLOUD_API_ROOT: cloud.root,
      ENABLE_CLOUD_FALLBACK: "1",
      ENABLE_CLOUD_GETUPDATES_FALLBACK: "0",
      ENABLE_CLOUD_GETUPDATES_ON_LOCAL_EMPTY: "0",
      TELEGRAM_OFFSET_DIR: "/path/that/does/not/exist",
      CLOUD_FILE_FALLBACK_MAX_BYTES: String(CLOUD_FILE_LIMIT),
      BUFFER_LIMIT_BYTES: String(8 * 1024 * 1024),
      LOCAL_HEALTH_TTL_MS: "1",
      LOCAL_UNHEALTHY_COOLDOWN_MS: "1",
      LOCAL_HEALTH_TIMEOUT_MS: "1000",
      UPSTREAM_TIMEOUT_MS: "2000",
      LOCAL_GETFILE_MAX_ATTEMPTS: "3",
      LOCAL_GETFILE_RETRY_BASE_MS: "1",
      LOCAL_GETFILE_UPSTREAM_TIMEOUT_MS: "250",
      LOCAL_GETFILE_DOWNLOAD_TIMEOUT_MS: "250",
      LOCAL_GETUPDATES_TIMEOUT_SECONDS: "10",
      LOCAL_GETUPDATES_MAX_ATTEMPTS: "4",
      LOCAL_GETUPDATES_RETRY_BASE_MS: "300",
      LOCAL_GETUPDATES_UPSTREAM_TIMEOUT_MS: "15000",
      CLOUD_PENDING_PROBE_TTL_MS: "5000",
      CLOUD_PENDING_FALLBACK_DELAY_MS: "60000",
      CLOUD_FRESH_UPDATE_MAX_AGE_MS: String(6 * 60 * 60 * 1000),
      LOCAL_VIRTUAL_OFFSET_SKEW_MIN: "1000000",
      LOCAL_UPDATE_STATE_SEED: "",
      FILE_INFO_CACHE_TTL_MS: "300000",
      FILE_UPDATE_INFO_CACHE_TTL_MS: "1800000",
      LOCAL_FILE_PATH_REWRITE_FROM: "/container-data",
      LOCAL_FILE_PATH_REWRITE_TO: "/host-data",
      ...options.env,
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  child.stdout.setEncoding("utf8");
  child.stderr.setEncoding("utf8");
  child.stdout.on("data", (chunk) => { output.value += chunk; });
  child.stderr.on("data", (chunk) => { output.value += chunk; });

  const expected = `listening=127.0.0.1:${port}`;
  await waitForReady(child, output, expected);

  t.after(async () => {
    if (child.exitCode == null) {
      child.kill("SIGTERM");
      await once(child, "exit");
    }
    await Promise.all([local.close(), cloud.close()]);
  });

  return {
    local,
    cloud,
    output,
    child,
    proxyRoot: `http://127.0.0.1:${port}`,
  };
}

export async function getFile(proxyRoot, token, fileId) {
  const { status, payload } = await rawGetFile(proxyRoot, token, fileId);
  assert.equal(status, 200, JSON.stringify(payload));
  assert.equal(payload.ok, true, JSON.stringify(payload));
  return payload.result;
}

export async function rawGetFile(proxyRoot, token, fileId) {
  const response = await fetch(`${proxyRoot}/bot${token}/getFile?file_id=${encodeURIComponent(fileId)}`);
  return { status: response.status, payload: await response.json() };
}

export function encodeFilePath(filePath) {
  return filePath.split("/").map(encodeURIComponent).join("/");
}

export async function downloadFile(proxyRoot, token, filePath) {
  const response = await fetch(`${proxyRoot}/file/bot${token}/${encodeFilePath(filePath)}`);
  return { status: response.status, body: await response.text() };
}

export async function getUpdates(proxyRoot, token, offset) {
  const { status, payload } = await rawGetUpdates(proxyRoot, token, offset);
  assert.equal(status, 200, JSON.stringify(payload));
  assert.equal(payload.ok, true, JSON.stringify(payload));
  return payload.result;
}

export async function rawGetUpdates(proxyRoot, token, offset) {
  const response = await fetch(`${proxyRoot}/bot${token}/getUpdates?offset=${offset}`);
  const payload = await response.json();
  return { status: response.status, payload };
}

export async function rawBotApiRequest(proxyRoot, token, method, payload) {
  const response = await fetch(`${proxyRoot}/bot${token}/${method}`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(payload),
  });
  return { status: response.status, payload: await response.json() };
}

export function healthyGetMe(request, healthy = true) {
  if (request.kind === "api" && request.method === "getMe") {
    return healthy
      ? json(200, { ok: true, result: { id: Number(request.token.split(":", 1)[0]) } })
      : json(503, { ok: false, description: "local unhealthy" });
  }
  return null;
}
