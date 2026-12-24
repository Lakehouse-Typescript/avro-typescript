import assert from 'node:assert/strict';
import { test } from 'node:test';
import { readAvro, streamAvro, writeAvro } from '../dist/index.js';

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
