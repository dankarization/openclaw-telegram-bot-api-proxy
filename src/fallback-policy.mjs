import { isMultipartUploadRequest } from "./request-parsing.mjs";

// Эти методы повторяются через cloud и после ответа local 5xx.
const safeAfterServerError = new Set([
  "getMe", "getUpdates", "getWebhookInfo", "deleteWebhook", "getFile",
  "editMessageText", "editMessageCaption", "editMessageReplyMarkup", "deleteMessage",
  "setMessageReaction", "deleteMessageReaction", "deleteAllMessageReactions",
  "answerCallbackQuery", "sendChatAction",
  "setMyCommands", "deleteMyCommands", "setMyDescription", "setMyShortDescription", "setMyName", "setChatMenuButton",
].map((method) => method.toLowerCase()));

// Повтор этих методов ничего не дублирует, даже если local успел выполнить запрос.
const repeatableMethod = /^(get|set|edit|delete|answer|pin|unpin)|^sendChatAction$|Draft$/iu;

// Эти методы меняют владельца токена или webhook.
const localOnlyMethods = new Set(["close", "logOut", "setWebhook"]);

export function isRepeatable(method) {
  return repeatableMethod.test(method);
}

export function retryInCloudAfterStatus(method, statusCode) {
  return statusCode === 401 || statusCode === 404
    || (statusCode >= 500 && safeAfterServerError.has(method.toLowerCase()));
}

export function cloudPolicy(method, req, { cloudFallback, cloudPollFallback }) {
  const deny = (reason) => ({ allowed: false, reason });
  if (!cloudFallback) return deny("fallback-disabled");
  if (method === "getUpdates" && !cloudPollFallback) return deny("cloud-getupdates-fallback-disabled");
  if (localOnlyMethods.has(method)) return deny("local-only-method");
  if (isMultipartUploadRequest(req)) return deny("multipart-upload-local-only");
  return { allowed: true, reason: "allowed" };
}
