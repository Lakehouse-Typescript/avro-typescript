/** A stream awaits one input operation at a time. Keep one listener for its
 * lifetime, without retaining a promise reaction for every completed row. */
export class StreamCancellation {
  private interrupt: ((reason: unknown) => void) | undefined;

  constructor(readonly signal: AbortSignal, private readonly onAbort?: () => void) {
    if (signal.aborted) {
      this.abort();
    } else {
      signal.addEventListener('abort', this.abort, { once: true });
    }
  }

  private readonly abort = () => {
    this.interrupt?.(this.signal.reason);
    this.onAbort?.();
  };

  wait<T>(value: T | PromiseLike<T>): T | PromiseLike<T> {
    // Keep synchronous decoders on the native await path.
    if (value === null || (typeof value !== 'object' && typeof value !== 'function') ||
      !('then' in value)) {
      return value;
    }
    return new Promise<T>((resolve, reject) => {
      this.interrupt = reject;
      // Observe late failures even if calling the producer itself aborted.
      Promise.resolve(value).then(
        result => { this.interrupt = undefined; resolve(result); },
        error => { this.interrupt = undefined; reject(error); },
      );
      if (this.signal.aborted) {
        reject(this.signal.reason);
      }
    });
  }

  dispose() {
    this.interrupt = undefined;
    this.signal.removeEventListener('abort', this.abort);
  }
}

/** Interrupt the pending block once, without racing a promise for every row. */
export async function* writeCancellableBlocks(
  records: AsyncIterable<unknown> | Iterable<unknown>,
  signal: AbortSignal,
  append: (row: unknown) => boolean,
  flush: () => Iterable<Buffer>,
): AsyncGenerator<Buffer, void, unknown> {
  const asyncInput = (records as Partial<AsyncIterable<unknown>>)[Symbol.asyncIterator]?.();
  const syncInput = asyncInput ? undefined : (records as Iterable<unknown>)[Symbol.iterator]();
  let closed = false;
  async function fill() {
    for (;;) {
      signal.throwIfAborted();
      // Like for-await, prefer the async iterator and unwrap promised sync values.
      let item: IteratorResult<unknown>;
      if (asyncInput) {
        item = await asyncInput.next();
      } else {
        const { done = false, value } = syncInput!.next();
        item = { done, value: await value };
      }
      signal.throwIfAborted();
      if (item.done) {
        closed = true;
        return false;
      }
      const full = append(item.value);
      signal.throwIfAborted();
      if (full) {
        return true;
      }
    }
  }

  async function close() {
    if (!closed) {
      closed = true;
      await (asyncInput ?? syncInput!).return?.();
    }
  }
  const cancellation = new StreamCancellation(signal, () => {
    // Abort can fire inside a synchronous generator's next(). Let it yield
    // before calling return(), and never wait behind a stalled async pull.
    queueMicrotask(() => { void close().catch(() => {}); });
  });
  try {
    while (await cancellation.wait(fill())) {
      signal.throwIfAborted();
      yield* flush();
    }
  } catch (error) {
    // Preserve the original failure if cleanup also fails.
    void close().catch(() => {});
    signal.throwIfAborted();
    throw error;
  } finally {
    try {
      if (!closed) {
        await cancellation.wait(close());
      }
    } finally {
      cancellation.dispose();
    }
  }
}
