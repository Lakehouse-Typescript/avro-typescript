import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readAvro, writeAvroStream } from '../dist/index.js';

const schema = {
  type: 'record', name: 'Item',
  fields: [{ name: 'id', type: 'int' }, { name: 'name', type: 'string' }],
};

async function collect(stream) {
  const chunks = [];
  for await (const chunk of stream) chunks.push(chunk);
  return Buffer.concat(chunks);
}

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
