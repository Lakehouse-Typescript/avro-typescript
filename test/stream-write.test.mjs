import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readAvro, writeAvroStream } from '../dist/index.js';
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
