import assert from 'node:assert/strict';
import { getEventListeners } from 'node:events';
import { test } from 'node:test';
import { setImmediate as nextTurn } from 'node:timers/promises';
import * as node from '../dist/index.js';
import * as browser from '../dist/browser.js';

async function afterHeader(stream) {
  for (let i = 0; i < 3; i++) {
    assert.equal((await stream.next()).done, false);
  }
}

async function cancel(controller, stream, pending) {
  const reason = new Error('stop streaming');
  controller.abort(reason);
  // The pending operation must settle without the producer ever responding.
  await assert.rejects(Promise.race([pending, nextTurn()]), error => error === reason);
  assert.equal((await stream.next()).done, true);
  assert.equal(getEventListeners(controller.signal, 'abort').length, 0);
}

for (const [runtime, lib] of [['Node', node], ['browser', browser]]) {
  test(`${runtime} cancels a stalled record pull without waiting for iterator cleanup`, async () => {
    const controller = new AbortController();
    const started = Promise.withResolvers();
    const row = Promise.withResolvers();
    const cleanup = Promise.withResolvers();
    let returns = 0;
    const source = {
      [Symbol.asyncIterator]() { return this; },
      next() { started.resolve(); return row.promise; },
      return() { returns++; return cleanup.promise; },
    };
    const stream = lib.writeAvroStream('int', source, { signal: controller.signal });
    await afterHeader(stream);
    const pending = stream.next();
    await started.promise;
    await cancel(controller, stream, pending);
    assert.equal(returns, 1);
    row.reject(new Error('late row failure'));
    cleanup.reject(new Error('late cleanup failure'));
  });

  test(`${runtime} cancels a promised row from a synchronous generator`, async () => {
    const controller = new AbortController();
    const row = Promise.withResolvers();
    let closed = false;
    function* records() {
      try {
        yield row.promise;
        assert.fail('pulled another row');
      } finally {
        closed = true;
      }
    }
    const stream = lib.writeAvroStream('int', records(), { signal: controller.signal });
    await afterHeader(stream);
    const pending = stream.next();
    await nextTurn();
    await cancel(controller, stream, pending);
    assert.equal(closed, true);
    row.resolve(42);
  });

  test(`${runtime} cancellation within next lets a synchronous generator unwind`, async () => {
    const controller = new AbortController();
    let closed = false;
    function* records() {
      try {
        controller.abort();
        yield 1;
        assert.fail('pulled another row');
      } finally {
        closed = true;
      }
    }
    const stream = lib.writeAvroStream('int', records(), { signal: controller.signal });
    await afterHeader(stream);
    await assert.rejects(stream.next(), error => error === controller.signal.reason);
    assert.equal(closed, true);
  });

  test(`${runtime} abort closes a paused writer before the consumer resumes`, async () => {
    const controller = new AbortController();
    let returns = 0;
    const source = {
      [Symbol.asyncIterator]() { return this; },
      async next() { return { value: 'a'.repeat(65536), done: false }; },
      async return() { returns++; return { done: true }; },
    };
    const stream = lib.writeAvroStream('string', source, { signal: controller.signal });
    await afterHeader(stream);
    await stream.next();
    controller.abort();
    await nextTurn();
    assert.equal(returns, 1);
    await assert.rejects(stream.next(), error => error === controller.signal.reason);
    assert.equal(returns, 1);
  });

  test(`${runtime} cancels stalled range reads for both source interfaces`, async () => {
    const bytes = lib.writeAvro('string', ['a'.repeat(1024)], { codec: 'null' });
    for (const method of ['read', 'readRange']) {
      const controller = new AbortController();
      const started = Promise.withResolvers();
      const request = Promise.withResolvers();
      const source = {
        size: bytes.length,
        [method](offset, size, signal) {
          assert.equal(signal, controller.signal);
          if (offset === 0) {
            return bytes.subarray(0, size);
          }
          started.resolve();
          return request.promise;
        },
      };
      const stream = lib.streamAvro(source, { signal: controller.signal });
      const pending = stream.next();
      await started.promise;
      await cancel(controller, stream, pending);
      request.reject(new Error('late transport failure'));
    }
  });

  test(`${runtime} cancels pending validation and closes the byte source`, async () => {
    const controller = new AbortController();
    const started = Promise.withResolvers();
    const validation = Promise.withResolvers();
    let closed = false;
    async function* chunks() {
      try {
        yield lib.writeAvro('int', [1, 2]);
      } finally {
        closed = true;
      }
    }
    const stream = lib.streamAvro(chunks(), {
      signal: controller.signal,
      decodeRecord() { started.resolve(); return validation.promise; },
    });
    const pending = stream.next();
    await started.promise;
    await cancel(controller, stream, pending);
    assert.equal(closed, true);
    validation.reject(new Error('late validation failure'));
  });

  test(`${runtime} releases a reader even when its cancel hook stalls`, async () => {
    const controller = new AbortController();
    const started = Promise.withResolvers();
    const cleanup = Promise.withResolvers();
    const reasons = [];
    const bytes = new ReadableStream({
      pull() { started.resolve(); },
      cancel(reason) { reasons.push(reason); return cleanup.promise; },
    });
    const stream = lib.streamAvro(bytes, { signal: controller.signal });
    const pending = stream.next();
    await started.promise;
    await cancel(controller, stream, pending);
    assert.equal(bytes.locked, false);
    assert.deepEqual(reasons, [controller.signal.reason]);
    cleanup.reject(new Error('late cancel failure'));
  });

  test(`${runtime} a completed stream releases listeners and preserves row order`, async () => {
    const { signal } = new AbortController();
    const values = Array.from({ length: 1025 }, (_, i) => i);
    const chunks = lib.writeAvroStream('int', values.map(value => Promise.resolve(value)), { signal });
    const rows = lib.streamAvro(chunks, { signal, decodeRecord: async row => row });
    assert.deepEqual(await Array.fromAsync(rows), values);
    assert.equal(getEventListeners(signal, 'abort').length, 0);
  });

  test(`${runtime} respects abort when paused on the last row in a range`, async () => {
    const controller = new AbortController();
    const stream = lib.streamAvro(lib.writeAvro('int', [42]), { signal: controller.signal });
    assert.equal((await stream.next()).value, 42);
    controller.abort();
    await assert.rejects(stream.next(), error => error === controller.signal.reason);
  });
}
