import type { AvroChunks } from '../index.js';
import { IcebergError } from '../errors.js';
import { checkReadLimit } from '../io/read-limits.js';
import { type avroBlockLimits, readAvroBlockPrefix } from './container.js';
import { AVRO_SYNC_BYTES, magic, readAvroHeader } from './container-header.js';
import { AvroCollectionBudget, AvroCursor, maxAvroCollectionItems } from './datum.js';
import type { StreamCancellation } from './stream-cancellation.js';

function openChunks(source: AvroChunks) {
  if ('getReader' in source) {
    const reader = source.getReader();
    return {
      next: () => reader.read(),
      async close(done: boolean, reason: unknown) {
        try {
          if (!done) {
            // Release the lock even if the underlying cancel hook stalls.
            return reader.cancel(reason);
          }
        } finally {
          reader.releaseLock();
        }
      },
    };
  }
  const iterator = source[Symbol.asyncIterator]();
  return {
    next: () => iterator.next(),
    async close(done: boolean) {
      if (!done) await iterator.return?.();
    },
  };
}

/** Keep the current input chunk and one partially assembled header or block. */
export class AvroChunkReader {
  private readonly input: ReturnType<typeof openChunks>;
  private pending: Buffer = Buffer.alloc(0);
  private bytes: Buffer = Buffer.alloc(0);
  private length = 0;
  private ended = false;
  private closing?: Promise<void>;
  private readonly signal: AbortSignal | undefined;

  constructor(source: AvroChunks, private readonly cancellation?: StreamCancellation) {
    this.signal = cancellation?.signal;
    this.input = openChunks(source);
    this.signal?.addEventListener('abort', this.abort, { once: true });
  }

  private readonly abort = () => {
    // A paused consumer may never call next() again.
    void this.close().catch(() => {});
  };

  async close() {
    this.signal?.removeEventListener('abort', this.abort);
    this.closing ??= this.input.close(this.ended, this.signal?.reason);
    // An async generator can queue return() behind a stalled next().
    if (this.signal?.aborted) {
      void this.closing.catch(() => {});
      return;
    }
    if (this.cancellation) {
      await this.cancellation.wait(this.closing);
    } else {
      await this.closing;
    }
  }

  private async pull() {
    const { signal } = this;
    while (!this.pending.length && !this.ended) {
      signal?.throwIfAborted();
      try {
        const next = this.input.next();
        const chunk = this.cancellation ? await this.cancellation.wait(next) : await next;
        if (chunk.done) this.ended = true;
        else {
          const bytes = chunk.value;
          if (!(bytes instanceof Uint8Array)) {
            throw new IcebergError('INVALID_ARGUMENT', 'Expected Uint8Array Avro stream chunks');
          }
          this.pending = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        }
      } finally {
        signal?.throwIfAborted();
      }
    }
    return !this.ended;
  }

  // Grow with bytes received, even when a truncated stream declares a large size.
  private async fill(end: number, headerLimit?: number) {
    if (headerLimit !== undefined) checkReadLimit(end, headerLimit, 'Avro header size');
    while (this.length < end) {
      if (!this.pending.length && !await this.pull()) {
        throw new IcebergError('CORRUPT_DATA',
          headerLimit === undefined ? 'Truncated Avro block' : 'Truncated Avro header');
      }
      const take = Math.min(end - this.length, this.pending.length);
      const needed = this.length + take;
      if (this.bytes.length < needed) {
        const capacity = Math.min(headerLimit ?? Math.max(end, 20),
          Math.max(needed, 256, this.bytes.length * 2));
        const next = Buffer.allocUnsafe(capacity);
        this.bytes.copy(next, 0, 0, this.length);
        this.bytes = next;
      }
      this.pending.copy(this.bytes, this.length, 0, take);
      this.pending = this.pending.subarray(take);
      this.length = needed;
    }
  }

  private async appendLong(headerLimit?: number) {
    for (let i = 0; i < 10; i++) {
      await this.fill(this.length + 1, headerLimit);
      if (this.bytes[this.length - 1]! < 128) return;
    }
    throw new IcebergError('CORRUPT_DATA', 'Invalid Avro long');
  }

  async readHeader(limit: number) {
    await this.fill(magic.length, limit);
    if (!this.bytes.subarray(0, magic.length).equals(magic)) {
      throw new IcebergError('CORRUPT_DATA', 'Expected an Avro object container');
    }
    // Frame the metadata map once. Re-parsing every partial header would make
    // a large map delivered in small chunks quadratic in the number of entries.
    const long = async () => {
      const start = this.length;
      await this.appendLong(limit);
      return new AvroCursor(this.bytes, start).readLong();
    };
    const entries = new AvroCollectionBudget(maxAvroCollectionItems);
    for (;;) {
      const count = await long();
      entries.take(Math.abs(count));
      if (!count) break;
      if (count < 0) {
        const size = await long();
        if (size < 0) throw new IcebergError('CORRUPT_DATA', 'Invalid Avro collection block size');
        await this.fill(this.length + size, limit);
      } else {
        // Each key and each value has its own length in bytes.
        for (let i = 0; i < count * 2; i++) {
          const size = await long();
          if (size < 0) throw new IcebergError('CORRUPT_DATA', 'Invalid Avro metadata length');
          await this.fill(this.length + size, limit);
        }
      }
    }
    await this.fill(this.length + AVRO_SYNC_BYTES, limit);
    const header = readAvroHeader(this.bytes.subarray(0, this.length), false);
    if (!header) throw new IcebergError('CORRUPT_DATA', 'Truncated Avro header');
    // The header's sync marker points into this buffer.
    this.bytes = Buffer.alloc(0);
    return header;
  }

  async readBlock(limits: ReturnType<typeof avroBlockLimits>) {
    this.signal?.throwIfAborted();
    if (!await this.pull()) return;
    this.length = 0;
    await this.appendLong();
    await this.appendLong();
    const { count, size } = readAvroBlockPrefix(this.bytes.subarray(0, this.length), 0, limits);
    const length = size + AVRO_SYNC_BYTES;
    if (this.pending.length >= length) {
      const payload = this.pending.subarray(0, length);
      this.pending = this.pending.subarray(length);
      return { count, size, payload };
    }
    this.length = 0;
    await this.fill(length);
    return { count, size, payload: this.bytes.subarray(0, length) };
  }
}
