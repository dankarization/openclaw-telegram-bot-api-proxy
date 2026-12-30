import { writeSync } from "node:fs";

function hideTokens(message) {
  return String(message)
    .replace(/\/((?:file\/)?bot)(\d+):[^/\s]+/gu, "/$1$2:<hidden-token>")
    .replace(/\b(\d{5,}):[A-Za-z0-9_-]{20,}\b/gu, "$1:<hidden-token>")
    .replace(/[\r\n]+/gu, " ");
}

function write(fd, message) {
  try {
    writeSync(fd, `${new Date().toISOString()} ${hideTokens(message)}\n`);
  } catch {
    // Полный диск или закрытый поток журнала не должен останавливать proxy.
  }
}

export const log = (message) => write(1, message);
export const logError = (message) => write(2, message);

export function errorReason(error) {
  return error.code || error.name || "unknown";
}

export function errorFields(error) {
  return `reason=${errorReason(error)} message=${JSON.stringify(String(error.message).slice(0, 220))}`;
}
