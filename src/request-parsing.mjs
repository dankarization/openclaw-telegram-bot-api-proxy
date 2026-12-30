// Имена методов, от которых зависит маршрут; local API принимает их в любом регистре.
const ROUTED_METHODS = new Map(
  ["getUpdates", "getFile", "close", "logOut", "setWebhook"].map((method) => [method.toLowerCase(), method]),
);
const HOP_BY_HOP_HEADERS = new Set([
  "connection", "host", "keep-alive", "proxy-authenticate", "proxy-authorization",
  "te", "trailer", "transfer-encoding", "upgrade",
]);

export function canonicalMethodName(method) {
  return ROUTED_METHODS.get(method.toLowerCase()) ?? method;
}

export function botIdFromToken(token) {
  return token.split(":", 1)[0];
}

// Local API раскодирует путь до разбора, поэтому делаем так же: иначе закодированный
// метод обошёл бы правила proxy.
export function parseRoute(reqUrl) {
  const rawPath = reqUrl.split("?", 1)[0];
  let path;
  try {
    path = decodeURIComponent(rawPath);
  } catch {
    return { method: "unknown", token: "", error: "Malformed percent-encoding in Telegram Bot API path" };
  }
  // new URL и nginx сворачивают «..» и «\», и запрос ушёл бы не в тот метод, который мы проверили.
  if (/\\|(?:^|\/)\.{1,2}(?:\/|$)/u.test(path)) {
    return { method: "unknown", token: "", error: "Dot segments and backslashes are not allowed in Telegram Bot API paths" };
  }
  const file = path.match(/^\/file\/bot([^/]+)(?:\/(.*))?$/su);
  if (file) return { method: "file", token: file[1], filePath: file[2] ?? "" };
  const [, token = "", rest = ""] = path.match(/^\/bot([^/]+)(?:\/(.*))?$/su) ?? [];
  if (!token) return { method: "unknown", token };
  if (rest.startsWith("test/")) {
    return { method: "unknown", token, error: "Telegram Bot API test-DC routes are not supported by this proxy" };
  }
  const method = rest.match(/^[^/?#]+/u)?.[0];
  if (!method) return { method: "unknown", token, error: "Telegram Bot API method must be present in the request path" };
  return { method: canonicalMethodName(method), token };
}

function contentType(req) {
  return String(req.headers["content-type"] ?? "").toLowerCase();
}

export function isMultipartUploadRequest(req) {
  return contentType(req).includes("multipart/form-data");
}

export function parseInteger(value) {
  const parsed = Number.parseInt(value, 10);
  return Number.isNaN(parsed) ? null : parsed;
}

export function exactSafeNonNegativeInteger(value) {
  const parsed = /^(0|[1-9]\d*)$/u.test(String(value)) ? Number(value) : NaN;
  return Number.isSafeInteger(parsed) ? parsed : null;
}

function parseBody(req, body) {
  if (body.length === 0) return null;
  const type = contentType(req);
  if (type.includes("x-www-form-urlencoded")) return new URLSearchParams(body.toString());
  if (!type.includes("application/json")) return null;
  try {
    const payload = JSON.parse(body);
    return payload && typeof payload === "object" ? payload : null;
  } catch {
    return null;
  }
}

function parseUrl(req) {
  return new URL(req.url, "http://proxy.local");
}

// Значение из query важнее значения из тела.
export function requestParam(req, body, name) {
  const fromQuery = parseUrl(req).searchParams.get(name);
  if (fromQuery) return fromQuery;
  const params = parseBody(req, body);
  return params instanceof URLSearchParams ? params.get(name) : params?.[name];
}

export function withParams(req, body, changes) {
  const url = parseUrl(req);
  const params = parseBody(req, body);
  let newBody = body;
  if (params instanceof URLSearchParams) {
    for (const [name, value] of Object.entries(changes)) params.set(name, value);
    newBody = Buffer.from(params.toString());
  } else if (params) {
    newBody = Buffer.from(JSON.stringify({ ...params, ...changes }));
  }
  let reqUrl = req.url;
  for (const [name, value] of Object.entries(changes)) {
    if (params && !url.searchParams.has(name)) continue;
    url.searchParams.set(name, value);
    reqUrl = url.pathname + url.search;
  }
  return { req: { method: req.method, headers: req.headers, url: reqUrl }, body: newBody };
}

export function capPollTimeout(req, body, maxSeconds) {
  // Без timeout Telegram отвечает сразу, поэтому добавлять его нельзя.
  const timeout = parseInteger(requestParam(req, body, "timeout"));
  return timeout > maxSeconds ? withParams(req, body, { timeout: maxSeconds }) : { req, body };
}

export function copyHeaders(headers) {
  return Object.fromEntries(Object.entries(headers).filter(([name]) => !HOP_BY_HOP_HEADERS.has(name.toLowerCase())));
}

export function canBufferRequest(req, method, bufferLimitBytes) {
  const type = contentType(req);
  if (method === "file" || type.includes("multipart/form-data")) return false;
  const length = req.headers["content-length"];
  if (length) return Number.parseInt(length, 10) <= bufferLimitBytes;
  return req.method === "GET" || req.method === "HEAD" || !type
    || type.includes("json") || type.includes("x-www-form-urlencoded");
}
