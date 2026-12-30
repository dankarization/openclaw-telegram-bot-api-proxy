// На каждого бота идёт один цикл getUpdates: на параллельный запрос Telegram отвечает 409.
export class PerBotPollCoordinator {
  #lanes = new Map();
  #maxPending;
  #shutdown = new AbortController();

  constructor(maxPending = 4) {
    this.#maxPending = maxPending;
  }

  // Место занимается до чтения тела, чтобы незавершённые запросы не копились в памяти.
  async run(botId, readBody, poll, signal) {
    const lane = this.#lanes.get(botId) ?? { admitted: 0, tail: Promise.resolve() };
    if (lane.admitted > this.#maxPending) {
      throw Object.assign(new Error("getUpdates queue is full"), { code: "POLL_QUEUE_FULL" });
    }
    lane.admitted += 1;
    this.#lanes.set(botId, lane);
    try {
      // Отменённый запрос стоит в очереди до конца активного, поэтому тело и poll сразу отпускаем.
      let job = { body: await readBody(), poll };
      signal?.throwIfAborted();
      let started = false;
      const turn = lane.tail.then(() => {
        signal?.throwIfAborted();
        this.#shutdown.signal.throwIfAborted();
        started = true;
        return job.poll(job.body, this.#shutdown.signal);
      });
      lane.tail = turn.catch(() => {});
      return await new Promise((resolve, reject) => {
        turn.then(resolve, reject);
        // Начатый цикл доводим до конца: Telegram уже мог применить offset.
        signal?.addEventListener("abort", () => {
          if (started) return;
          job = null;
          reject(signal.reason);
        }, { once: true });
      });
    } finally {
      lane.admitted -= 1;
      if (lane.admitted === 0) this.#lanes.delete(botId);
    }
  }

  close(reason) {
    this.#shutdown.abort(reason);
  }
}
