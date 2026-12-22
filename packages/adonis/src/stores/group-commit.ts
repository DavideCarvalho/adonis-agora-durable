interface Entry<I, O> {
  item: I;
  resolve: (out: O) => void;
  reject: (err: unknown) => void;
}

/**
 * Group commit: independent writes that are asked for while others are being committed go out together
 * in the next commit, so a busy engine pays the database one commit for many runs instead of one each.
 *
 * Nothing waits for company: with a lane free a write leaves at once, alone, so an idle engine's
 * latency is what it was. A batch that fails is run again one write at a time, so a bad row (or a
 * deadlock victim) fails only its own caller.
 */
export class GroupCommit<I, O> {
  readonly #queue: Array<Entry<I, O>> = [];
  #flying = 0;
  readonly #commit: (items: I[]) => Promise<O[]>;
  readonly #kindOf: (item: I) => string;
  readonly #idOf: (item: I) => string;
  readonly #lanes: number;
  readonly #max: number;

  /**
   * @param commit writes a batch atomically, and answers each item in order
   * @param kindOf items of different kinds never share a batch
   * @param idOf what an item writes: two items of one id never share a batch, nor swap places
   * @param lanes how many batches may be in flight at once
   * @param max the most items one batch carries
   */
  constructor(
    commit: (items: I[]) => Promise<O[]>,
    kindOf: (item: I) => string,
    idOf: (item: I) => string,
    lanes = 2,
    max = 100,
  ) {
    this.#commit = commit;
    this.#kindOf = kindOf;
    this.#idOf = idOf;
    this.#lanes = lanes;
    this.#max = max;
  }

  run(item: I): Promise<O> {
    return new Promise((resolve, reject) => {
      this.#queue.push({ item, resolve, reject });
      this.#next();
    });
  }

  #next(): void {
    while (this.#flying < this.#lanes && this.#queue.length > 0) {
      const batch = this.#take();
      this.#flying += 1;
      void this.#send(batch).finally(() => {
        this.#flying -= 1;
        this.#next();
      });
    }
  }

  /** The next batch: the oldest item, and the ones behind it that can go with it. */
  #take(): Array<Entry<I, O>> {
    const [first] = this.#queue;
    if (this.#queue.length === 1) return this.#queue.splice(0);
    const kind = this.#kindOf((first as Entry<I, O>).item);
    const ids = new Set<string>();
    const batch: Array<Entry<I, O>> = [];
    const rest: Array<Entry<I, O>> = [];
    for (const entry of this.#queue) {
      const id = this.#idOf(entry.item);
      if (batch.length < this.#max && !ids.has(id) && this.#kindOf(entry.item) === kind) {
        batch.push(entry);
      } else rest.push(entry);
      ids.add(id);
    }
    this.#queue.splice(0, this.#queue.length, ...rest);
    return batch;
  }

  async #send(batch: Array<Entry<I, O>>): Promise<void> {
    try {
      const out = await this.#commit(batch.map((entry) => entry.item));
      for (const [i, entry] of batch.entries()) entry.resolve(out[i] as O);
    } catch (err) {
      if (batch.length === 1) {
        batch[0]?.reject(err);
        return;
      }
      for (const entry of batch) {
        await this.#commit([entry.item]).then(
          ([one]) => entry.resolve(one as O),
          (error) => entry.reject(error),
        );
      }
    }
  }
}
