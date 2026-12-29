import assert from 'node:assert/strict';
import { Readable } from 'node:stream';
import { test } from 'node:test';
import { AvroReadLimitError, AvroRecordError, streamAvro, writeAvro, writeAvroStream } from '../dist/index.js';
import * as browser from '../dist/browser.js';

async function* chunks(...parts) { yield* parts; }

async function* fragmented(bytes, width = 1) {
  // Every pull overwrites the same view, including the header sync marker.
  const scratch = new Uint8Array(width + 2).fill(255);
  for (let i = 0; i < bytes.length; i += width) {
    const part = bytes.subarray(i, i + width);
    scratch.set(part, 1);
    yield scratch.subarray(1, part.length + 1);
  }
}

for (const [name, read, write] of [
  ['Node', streamAvro, writeAvroStream],
  ['browser', browser.streamAvro, browser.writeAvroStream],
]) {
  test(`${name} reads the streaming writer directly, including empty chunks and split varints`, async () => {
    const rows = Array.from({ length: 1030 }, (_, i) => '東京' + i);
    for (const codec of ['null', 'deflate', 'snappy', 'zstandard']) {
      assert.deepEqual(await Array.fromAsync(read(write('string', rows, { codec }))), rows);
    }
    const nulls = Array(1025).fill(null);
    assert.deepEqual(await Array.fromAsync(read(write('null', nulls, { codec: 'null' }))), nulls);
    const bytes = writeAvro('string', rows, { codec: 'null', metadata: { note: 'b'.repeat(700) } });
    assert.deepEqual(await Array.fromAsync(read(fragmented(bytes))), rows);
    assert.deepEqual(await Array.fromAsync(read(new Response(bytes).body)), rows);
    assert.deepEqual(await Array.fromAsync(read(write('int', []))), []);
  });
}

test('a complete first block produces a row before the next pull, then break closes the writer', async () => {
  let pulls = 0, closed = false;
  async function* rows() {
    try {
      while (true) yield ++pulls;
    } finally { closed = true; }
  }
  for await (const value of streamAvro(writeAvroStream('int', rows()))) {
    assert.equal(value, 1);
    assert.equal(pulls, 1024);
    break;
  }
  assert.equal(pulls, 1024);
  assert.equal(closed, true);
});

test('reads Node chunks with schema evolution and asynchronous validation across blocks', async () => {
  const schema = { type: 'record', name: 'Log', fields: [{ name: 'id', type: 'int' }] };
  const readerSchema = { ...schema, fields: [
    { name: 'key', type: 'long', aliases: ['id'] }, { name: 'source', type: 'string', default: 'web' },
  ] };
  const rows = Array.from({ length: 1026 }, (_, id) => ({ id }));
  const source = Readable.from(writeAvroStream(schema, rows));
  const cause = new Error('invalid row');
  const results = [];
  await assert.rejects(async () => {
    for await (const id of streamAvro(source, {
      readerSchema,
      async decodeRecord(row, index) {
        assert.equal(row.key, BigInt(index));
        assert.equal(row.source, 'web');
        if (index === 1024) throw cause;
        return row.key;
      },
    })) results.push(id);
  }, error => error instanceof AvroRecordError && error.cause === cause && error.index === 1024);
  assert.equal(results.length, 1024);
  assert.equal(source.destroyed, true);
  await assert.rejects(streamAvro(writeAvroStream('string', []), { readerSchema: 'int' }).next(),
    /Cannot resolve Avro schema/);
});

test('reads negative metadata counts, multiple metadata blocks and an exact header budget', async () => {
  const sync = Buffer.alloc(16, 9);
  const header = Buffer.concat([
    Buffer.from('Obj\x01'), Buffer.from([1, 36, 22]), Buffer.from('avro.schema'),
    Buffer.from([10]), Buffer.from('"int"'), Buffer.from([2, 2, 97, 0, 0]), sync,
  ]);
  const data = Buffer.concat([header, Buffer.from([2, 2, 1]), sync]);
  assert.deepEqual(await Array.fromAsync(streamAvro(fragmented(data), { maxHeaderBytes: header.length })), [-1]);
  await assert.rejects(streamAvro(fragmented(data), { maxHeaderBytes: header.length - 1 }).next(),
    error => error instanceof AvroReadLimitError && error.resource === 'Avro header size');
});

test('checks block limits before requesting the body and retains decoded and collection limits', async () => {
  const parts = await Array.fromAsync(writeAvroStream('string', ['abc', 'def'], { codec: 'null' }));
  async function* prefix() {
    yield* parts.slice(0, 5);
    assert.fail('pulled the payload after a prefix exceeded the limit');
  }
  for (const readLimits of [{ avroBlockRecords: 1 }, { avroStoredBlockBytes: 1 }]) {
    await assert.rejects(streamAvro(prefix(), { readLimits }).next(), AvroReadLimitError);
  }
  await assert.rejects(streamAvro(chunks(...parts), { readLimits: { avroDecodedBlockBytes: 1 } }).next(),
    AvroReadLimitError);
  await assert.rejects(streamAvro(writeAvroStream({ type: 'array', items: 'int' }, [[1, 2]]), {
    readLimits: { avroCollectionItems: 1 },
  }).next(), AvroReadLimitError);
});

test('distinguishes clean boundaries, truncated frames, malformed chunks and source failures', async () => {
  const bytes = writeAvro('string', ['a'.repeat(128)], { codec: 'null' });
  const headerSize = writeAvro('string', [], { codec: 'null' }).length;
  for (const n of [0, 1, 3, 7, headerSize - 1, headerSize + 1, headerSize + 2, bytes.length - 1]) {
    await assert.rejects(streamAvro(fragmented(bytes.subarray(0, n), 3)).next(), { icebergCode: 'CORRUPT_DATA' });
  }
  const header = bytes.subarray(0, headerSize);
  assert.deepEqual(await Array.fromAsync(streamAvro(chunks(header))), []);
  await assert.rejects(streamAvro(chunks(header, Buffer.alloc(10, 128))).next(), /Invalid Avro long/);
  await assert.rejects(streamAvro(chunks(header, 'text')).next(), { icebergCode: 'INVALID_ARGUMENT' });
  bytes[bytes.length - 1] ^= 1;
  await assert.rejects(streamAvro(chunks(bytes)).next(), /Invalid Avro sync marker/);
  const reason = new Error('transport stopped');
  async function* source() { yield header; throw reason; }
  await assert.rejects(streamAvro(source()).next(), error => error === reason);
});

test('aborting a stalled pull releases the source once and propagates the caller reason', async () => {
  const controller = new AbortController();
  const reason = new Error('stop');
  let returned = 0;
  const started = Promise.withResolvers();
  const source = {
    [Symbol.asyncIterator]() { return this; },
    next() { started.resolve(); return new Promise(() => {}); },
    return() { returned++; return new Promise(() => {}); },
  };
  const stream = streamAvro(source, { signal: controller.signal });
  const first = stream.next();
  await started.promise;
  controller.abort(reason);
  await assert.rejects(first, error => error === reason);
  assert.equal(returned, 1);
  assert.equal((await stream.next()).done, true);
});

test('early return and abort release the browser reader and cancel an open stream', async () => {
  for (const abort of [false, true]) {
    const controller = new AbortController();
    const cancelled = Promise.withResolvers();
    const input = new ReadableStream({
      start(stream) { stream.enqueue(writeAvro('int', [1, 2])); },
      cancel(reason) { cancelled.resolve(reason); },
    });
    const stream = streamAvro(input, { signal: controller.signal });
    assert.equal((await stream.next()).value, 1);
    if (abort) controller.abort(new Error('stop preview'));
    else await stream.return();
    assert.equal(await cancelled.promise, controller.signal.reason);
    if (abort) await assert.rejects(stream.next(), error => error === controller.signal.reason);
    assert.equal(input.locked, false);
  }
});
