import assert from 'node:assert/strict';
import { test } from 'node:test';
import { AvroReadLimitError, readAvro, streamAvro, writeAvro } from '../dist/index.js';

const writer = {
  type: 'record',
  name: 'Event',
  fields: [
    { name: 'id', type: 'int' },
    { name: 'old', type: 'string' },
  ],
};
const reader = {
  type: 'record',
  name: 'Event',
  fields: [
    { name: 'key', aliases: ['id'], type: 'long' },
    { name: 'active', type: 'boolean', default: true },
  ],
};
const bytes = writeAvro(writer, [{ id: 7, old: 'discarded' }], { codec: 'null' });
const source = {
  size: bytes.length,
  async readRange(offset, length) { return bytes.subarray(offset, offset + length); },
};

test('resolves aliases, promotions, defaults and removed fields in both readers', async () => {
  const file = readAvro(bytes, { readerSchema: reader });
  assert.deepEqual(file.schema, writer);
  assert.deepEqual([...file.records].map((row) => ({ ...row })), [{ key: 7n, active: true }]);
  assert.deepEqual((await Array.fromAsync(streamAvro(source, { readerSchema: reader })))
    .map((row) => ({ ...row })),
    [{ key: 7n, active: true }]);
});

test('preserves reader field order, record type and independent defaults', async () => {
  const readerSchema = {
    ...reader,
    fields: [
      { name: 'old', type: 'string' },
      { name: 'tags', type: { type: 'array', items: 'string' }, default: ['new'] },
      { name: '__proto__', aliases: ['id'], type: 'long' },
    ],
  };
  const data = writeAvro(writer, [{ id: 7, old: 'one' }, { id: 9, old: 'two' }]);
  const file = readAvro(data, { readerSchema });
  const streamed = streamAvro({
    size: data.length,
    async readRange(offset, length) { return data.subarray(offset, offset + length); },
  }, { readerSchema });
  for (const rows of [[...file.records], await Array.fromAsync(streamed)]) {
    const [first, second] = rows;
    assert.equal(first.constructor.name, 'Event');
    assert.deepEqual(Object.keys(first), ['old', 'tags', '__proto__']);
    assert.equal(first.__proto__, 7n);
    assert.equal(second.__proto__, 9n);
    assert.equal(first.old, 'one');
    assert.equal(second.old, 'two');
    first.tags.push('edited');
    assert.deepEqual(second.tags, ['new']);
  }
});

test('applies a leading default after reading the stored collection', () => {
  const items = { type: 'array', items: 'int' };
  const stored = { type: 'record', name: 'Batch', fields: [{ name: 'ids', type: items }] };
  const readerSchema = {
    ...stored,
    fields: [{ name: 'extra', type: items, default: [9, 10] }, ...stored.fields],
  };
  const data = writeAvro(stored, [{ ids: [1, 2, 3] }]);
  const file = readAvro(data, { readerSchema, readLimits: { avroCollectionItems: 2 } });
  // The wire value fails first, before the two default items can be charged.
  assert.throws(() => [...file.records], { name: 'AvroReadLimitError', actual: 3, limit: 2 });
});

test('rejects incompatible reader schemas before reading records', async () => {
  const incompatible = {
    type: 'record', name: 'Event',
    fields: [{ name: 'missing', type: 'string' }],
  };
  assert.throws(() => readAvro(bytes, { readerSchema: incompatible }));
  await assert.rejects(Array.fromAsync(streamAvro(source, { readerSchema: incompatible })));
});

test('preserves exact signed long defaults represented as strings', () => {
  const schema = {
    type: 'record', name: 'ExactDefault',
    fields: [{ name: 'n', type: 'long', default: '-9007199254740993' }],
  };
  const file = readAvro(writeAvro(schema, [{}], { codec: 'null' }));
  assert.equal([...file.records][0].n, -9007199254740993n);
});

const ids = { type: 'array', items: 'int' };
const original = {
  type: 'record', name: 'Batch',
  fields: [{ name: 'ids', type: ids }],
};
const expanded = {
  ...original,
  fields: [
    ...original.fields,
    { name: 'groups', type: { type: 'map', values: ids }, default: { extra: [3, 4] } },
  ],
};

for (const [label, schema] of [['stored values', expanded], ['reader defaults', original]]) {
  test(`counts nested ${label} against the same per-record limit in both readers`, async () => {
    const data = writeAvro(schema, [{ ids: [1] }, { ids: [1, 2] }], { codec: 'null' });
    const options = { readerSchema: expanded, readLimits: { avroCollectionItems: 4 } };
    const rows = readAvro(data, options).records[Symbol.iterator]();
    const stream = streamAvro({
      size: data.length,
      async readRange(offset, length) { return data.subarray(offset, offset + length); },
    }, options);
    const first = { ids: [1], groups: { extra: [3, 4] } };
    assert.deepEqual({ ...rows.next().value }, first);
    assert.deepEqual({ ...(await stream.next()).value }, first);

    const exceeded = (error) => {
      assert.ok(error instanceof AvroReadLimitError);
      assert.equal(error.actual, 5);
      assert.equal(error.limit, 4);
      assert.equal(error.unit, 'items');
      return true;
    };
    assert.throws(() => rows.next(), exceeded);
    await assert.rejects(stream.next(), exceeded);
  });
}
