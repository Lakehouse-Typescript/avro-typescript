import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readAvro, writeAvro, writeAvroStream } from '../dist/index.js';
import * as browser from '../dist/browser.js';
import { avroChunkEncoder } from '../dist/avro/container.js';

const schema = {
  type: 'record', name: 'Item',
  fields: [{ name: 'id', type: 'int' }, { name: 'name', type: 'string' }],
};

async function collect(stream) {
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  return Buffer.concat(chunks);
}

test('resets collection limits per record while sharing a block', () => {
  const encoder = avroChunkEncoder(
    { type: 'array', items: { type: 'array', items: 'int' } },
    {}, 'null', undefined, { collectionItems: 3 },
  );
  const rows = [[[1, 2]], [[3, 4]]];
  const chunks = [...encoder.blocks(rows)];
  assert.equal(chunks.length, 4);
  const file = readAvro(Buffer.concat([...encoder.header, ...chunks]));
  assert.deepEqual([...file.records], rows);
  assert.throws(() => [...encoder.blocks([rows[0], [[1, 2, 3]]])], {
    icebergCode: 'DATA_SIZE_LIMIT',
  });
});

test('flushes zero-byte records at the record limit', async () => {
  const rows = Array(1025).fill(null);
  const chunks = await Array.fromAsync(writeAvroStream('null', rows, { codec: 'null' }));
  assert.deepEqual([...chunks[3]], [128, 16]); // 1024 records
  assert.equal(chunks[5].length, 0);
  assert.deepEqual([...chunks[7]], [2]); // one remaining record
  assert.deepEqual([...readAvro(Buffer.concat(chunks)).records], rows);
});

test('retains flushed bytes when the next record grows the block', async () => {
  const rows = ['a'.repeat(65533), 'b', '界'.repeat(24000), 'c'];
  const chunks = await Array.fromAsync(writeAvroStream('string', rows, { codec: 'null' }));
  assert.equal(chunks[5].length, 65536);
  assert.deepEqual([...readAvro(Buffer.concat(chunks)).records], rows);
});

for (const [runtime, lib] of [['Node', { writeAvro, writeAvroStream }], ['browser', browser]]) {
  test(`${runtime} stream chunks can be transferred immediately across multiple blocks`, async () => {
    const rows = Array.from({ length: 2050 }, (_, index) => index);
    for (const codec of ['null', 'deflate', 'snappy', 'zstandard']) {
      const chunks = [];
      for await (const chunk of lib.writeAvroStream('int', rows, { codec })) {
        assert.equal(chunk.byteLength, chunk.buffer.byteLength);
        chunks.push(structuredClone(chunk, { transfer: [chunk.buffer] }));
      }
      assert.deepEqual([...readAvro(Buffer.concat(chunks)).records], rows);
      assert.deepEqual([...lib.writeAvro('int', [7]).subarray(0, 4)], [79, 98, 106, 1]);
    }
  });

  test(`${runtime} sinks can clear every chunk after copying it`, async () => {
    const rows = ['a'.repeat(65533), 'b'.repeat(100000), 'c'];
    const chunks = [];
    for await (const chunk of lib.writeAvroStream('string', rows, { codec: 'null' })) {
      chunks.push(Uint8Array.from(chunk));
      chunk.fill(0);
    }
    assert.deepEqual([...readAvro(Buffer.concat(chunks)).records], rows);
    assert.deepEqual([...lib.writeAvro('int', [7]).subarray(0, 4)], [79, 98, 106, 1]);
  });
}

test('synchronous inputs keep promise order and yield before pulling the next block', async () => {
  const values = [Promise.resolve(1), { then(resolve) { resolve(2); } }, 3];
  const data = await collect(writeAvroStream('int', values));
  assert.deepEqual([...readAvro(data).records], [1, 2, 3]);
  const rejection = new Error('source failed');
  await assert.rejects(collect(writeAvroStream('int', [Promise.reject(rejection)])), error => error === rejection);

  let pulls = 0;
  let closed = false;
  function* input() {
    try {
      while (pulls < 2048) yield pulls++;
    } finally { closed = true; }
  }
  const stream = writeAvroStream('int', input());
  for (let i = 0; i < 3; i++) await stream.next();
  assert.equal(pulls, 0);
  for (let i = 0; i < 4; i++) {
    await stream.next();
    assert.equal(pulls, 1024);
  }
  await stream.return();
  assert.equal(closed, true);
});

test('prefers an async iterator and preserves between-row cancellation of synchronous inputs', async () => {
  const both = {
    *[Symbol.iterator]() { assert.fail('used synchronous iterator'); },
    async *[Symbol.asyncIterator]() { yield 1; yield 2; },
  };
  assert.deepEqual([...readAvro(await collect(writeAvroStream('int', both))).records], [1, 2]);
  const controller = new AbortController();
  const reason = new Error('stop before encoding');
  function* input() {
    queueMicrotask(() => controller.abort(reason));
    yield { get id() { assert.fail('encoded after cancellation'); } };
    assert.fail('pulled after cancellation');
  }
  await assert.rejects(
    collect(writeAvroStream(schema, input(), { signal: controller.signal })),
    error => error === reason,
  );
});

test('writes one container from asynchronous records in bounded blocks', async () => {
  const rows = Array.from({ length: 2500 }, (_, id) => ({ id, name: `item-${id}` }));
  for (const codec of ['null', 'deflate', 'snappy', 'zstandard']) {
    let consumed = 0;
    async function* source() {
      for (const row of rows) { consumed++; yield row; }
    }
    const stream = writeAvroStream(schema, source(), { codec, metadata: { source: 'test' } });
    const chunks = [];
    for (let index = 0; index < 3; index++) chunks.push((await stream.next()).value);
    assert.equal(consumed, 0);
    const firstBlockPart = await stream.next();
    chunks.push(firstBlockPart.value);
    assert.ok(consumed < rows.length);
    for await (const chunk of stream) chunks.push(chunk);
    const file = readAvro(Buffer.concat(chunks));
    assert.equal(file.codec, codec);
    assert.equal(file.metadata.source.toString(), 'test');
    assert.deepEqual([...file.records].map((row) => ({ ...row })), rows);
  }
});

test('handles empty input, cancellation and early termination', async () => {
  const empty = readAvro(await collect(writeAvroStream(schema, [])));
  assert.deepEqual([...empty.records], []);
  const signal = AbortSignal.abort(new Error('stopped'));
  await assert.rejects(collect(writeAvroStream(schema, [], { signal })), /stopped/);
  let closed = false;
  async function* source() {
    try {
      for (let id = 0; id < 2000; id++) yield { id, name: 'item' };
    } finally { closed = true; }
  }
  const stream = writeAvroStream(schema, source());
  for (let index = 0; index < 4; index++) await stream.next();
  await stream.return();
  assert.equal(closed, true);
});

test('aborting at any chunk boundary stops output and closes the active source', async () => {
  // Three header chunks, then the count, size, data and sync marker.
  for (let chunks = 1; chunks <= 7; chunks++) {
    const controller = new AbortController();
    const reason = new Error(`cancel after chunk ${chunks}`);
    let pulled = 0;
    let closed = false;
    async function* source() {
      try {
        while (true) {
          pulled++;
          yield 'x'.repeat(65536);
        }
      } finally { closed = true; }
    }
    const stream = writeAvroStream('string', source(), { codec: 'null', signal: controller.signal });
    for (let i = 0; i < chunks; i++) assert.equal((await stream.next()).done, false);
    controller.abort(reason);
    await assert.rejects(stream.next(), error => error === reason);
    assert.equal(pulled, chunks <= 3 ? 0 : 1);
    assert.equal(closed, chunks > 3);
    assert.equal((await stream.next()).done, true);
  }
});

test('aborting also interrupts the final partial block after input ends', async () => {
  const controller = new AbortController();
  const stream = writeAvroStream('int', [42], { signal: controller.signal });
  for (let i = 0; i < 5; i++) assert.equal((await stream.next()).done, false);
  controller.abort();
  await assert.rejects(stream.next(), error => error === controller.signal.reason);
});

test('cancelling during record encoding prevents another source pull', async () => {
  const controller = new AbortController();
  function* source() {
    yield { id: 1, get name() { controller.abort(); return 'first'; } };
    assert.fail('pulled a record after cancellation');
  }
  const stream = writeAvroStream(schema, source(), { signal: controller.signal });
  await assert.rejects(collect(stream), error => error === controller.signal.reason);
});
