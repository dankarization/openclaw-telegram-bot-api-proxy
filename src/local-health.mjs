import { errorFields, errorReason, log } from "./operational-log.mjs";

// Состояние local API общее для всех ботов: любой его ответ освежает, сбой сети сбрасывает.
export class LocalHealth {
  #probe;
  #ttlMs;
  #cooldownMs;
  #up;
  #until = 0;
  #pending = null;

  constructor({ probe, ttlMs, cooldownMs }) {
    this.#probe = probe;
    this.#ttlMs = ttlMs;
    this.#cooldownMs = cooldownMs;
  }

  #set(up, reason) {
    if (up !== this.#up) log(up ? "local=up" : `local=down reason=${reason}`);
    this.#up = up;
    this.#until = Date.now() + (up ? this.#ttlMs : this.#cooldownMs);
  }

  markUp() {
    this.#set(true);
  }

  markDown(error) {
    this.#set(false, errorReason(error));
  }

  async isUp(token) {
    if (Date.now() < this.#until || !token) return this.#up ?? true;
    // Одновременные запросы ждут одну общую проверку.
    this.#pending ??= this.#probe(token).then(() => this.markUp(), (error) => {
      this.markDown(error);
      log(`method=getMe target=local action=healthcheck-failed ${errorFields(error)}`);
    }).finally(() => { this.#pending = null; });
    await this.#pending;
    return this.#up;
  }
}
