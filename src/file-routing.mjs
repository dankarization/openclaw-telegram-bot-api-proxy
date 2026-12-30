import { botIdFromToken, exactSafeNonNegativeInteger } from "./request-parsing.mjs";

class ExpiringMap {
  #entries = new Map();
  #ttlMs;
  #now;

  constructor(ttlMs, now) {
    this.#ttlMs = ttlMs;
    this.#now = now;
  }

  get(key) {
    const entry = this.#entries.get(key);
    return entry && this.#now() - entry.at < this.#ttlMs ? entry.value : undefined;
  }

  // Записи лежат по возрасту, поэтому чистка останавливается на первой живой.
  set(key, value) {
    const now = this.#now();
    this.#entries.delete(key);
    this.#entries.set(key, { at: now, value });
    for (const [oldKey, { at }] of this.#entries) {
      if (now - at < this.#ttlMs) break;
      this.#entries.delete(oldKey);
    }
  }
}

function* filesIn(value) {
  if (!value || typeof value !== "object") return;
  if (typeof value.file_id === "string" && value.file_id) yield value;
  for (const child of Object.values(value)) yield* filesIn(child);
}

// Помнит, откуда пришёл файл и какого он размера. Ключ — bot ID, токен не хранится.
export class FileRouter {
  #maxCloudBytes;
  #pathFrom;
  #pathTo;
  #byPath;
  #byFileId;

  constructor({ maxCloudBytes, pathTtlMs, fileIdTtlMs, pathFrom = "", pathTo = "", now = Date.now }) {
    this.#maxCloudBytes = maxCloudBytes;
    this.#pathFrom = pathFrom.replace(/\/+$/u, "");
    this.#pathTo = pathTo.replace(/\/+$/u, "");
    this.#byPath = new ExpiringMap(pathTtlMs, now);
    this.#byFileId = new ExpiringMap(fileIdTtlMs, now);
  }

  #hostPath(filePath) {
    if (!this.#pathFrom || !this.#pathTo) return filePath;
    const inside = filePath === this.#pathFrom || filePath.startsWith(`${this.#pathFrom}/`);
    return inside ? this.#pathTo + filePath.slice(this.#pathFrom.length) : filePath;
  }

  // Запоминает источник файла и возвращает его путь на хосте.
  observeGetFile(token, file, source) {
    const hostPath = source === "local" ? this.#hostPath(file.file_path) : file.file_path;
    const info = { source, size: exactSafeNonNegativeInteger(file.file_size) };
    for (const filePath of new Set([file.file_path, hostPath])) {
      this.#byPath.set(`${botIdFromToken(token)}:${filePath}`, info);
    }
    return hostPath;
  }

  observeUpdates(token, updates, source) {
    for (const file of filesIn(updates)) {
      const key = `${botIdFromToken(token)}:${file.file_id}`;
      const size = exactSafeNonNegativeInteger(file.file_size) ?? this.#byFileId.get(key)?.size ?? null;
      this.#byFileId.set(key, { source, size });
    }
  }

  getFilePolicy(token, fileId) {
    const { source, size } = this.#byFileId.get(`${botIdFromToken(token)}:${fileId}`) ?? {};
    const decide = (allowed, reason) => ({ allowed, reason, source, fileSize: size });
    if (size > this.#maxCloudBytes) return decide(false, "file-too-large");
    if (source === "cloud") return decide(true, "file-id-source-cloud");
    if (size != null) return decide(true, "file-id-confirmed-small");
    return decide(false, source ? "file-id-source-local-size-unknown" : "file-id-source-unknown");
  }

  // Скачивать из cloud можно только файл, который cloud сам и выдал.
  downloadPolicy(token, filePath) {
    const { source, size } = this.#byPath.get(`${botIdFromToken(token)}:${filePath}`) ?? {};
    if (size == null) return { allowed: false, reason: "file-size-unknown" };
    if (source === "local") return { allowed: false, reason: "file-source-local" };
    if (size > this.#maxCloudBytes) return { allowed: false, reason: "file-too-large" };
    return { allowed: true, reason: "file-source-cloud" };
  }
}
