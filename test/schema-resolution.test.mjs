import assert from 'node:assert/strict';
import { test } from 'node:test';
import { AvroReadLimitError, compileAvroDatum, readAvro, streamAvro, writeAvro } from '../dist/index.js';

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

test('long to float promotion rounds once on both sides of a binary32 midpoint', async () => {
  const inputs = [0n, 1n, -1n, -(1n << 63n), (1n << 63n) - 1n];
  const expected = [0, 1, -1, -(2 ** 63), 2 ** 63];
  for (let exponent = 24n; exponent <= 62n; exponent++) {
    const step = 1n << (exponent - 23n);
    // Alternate which neighbor has the even significand, including a
    // carry into the next exponent at the top of each range.
    for (const lower of [1n << exponent, (1n << exponent) + step, (2n << exponent) - step]) {
      const upper = lower + step;
      const midpoint = lower + step / 2n;
      const even = lower % (2n * step) === 0n ? lower : upper;
      for (const sign of [1n, -1n]) {
        inputs.push(sign * (midpoint - 1n), sign * midpoint, sign * (midpoint + 1n));
        expected.push(Number(sign * lower), Number(sign * even), Number(sign * upper));
      }
    }
  }
  const data = writeAvro('long', inputs, { codec: 'null' });
  const options = { readerSchema: 'float' };
  assert.deepEqual([...readAvro(data, options).records], expected);
  assert.deepEqual(await Array.fromAsync(streamAvro(data, options)), expected);
});

const status = { type: 'enum', name: 'Status', symbols: ['OK'] };
for (const [type, value, invalid, message] of [
  // 2^32 is one past the largest zigzag-encoded int.
  ['int', 2147483647, [0x80, 0x80, 0x80, 0x80, 0x10], 'Invalid Avro int'],
  // A one-item array containing enum index 1. Status has only index 0.
  [{ type: 'array', items: status }, ['OK'], [2, 2, 0], 'Invalid Avro enum index'],
  // Booleans have fixed width but still require per-item validation.
  [{ type: 'array', items: 'boolean' }, [true], [2, 2, 0], 'Invalid Avro boolean'],
]) {
  test(`${message} is reported even when the reader drops the field`, async () => {
    const schema = { ...writer, fields: [{ name: 'old', type }, writer.fields[0]] };
    const data = writeAvro(schema, [{ old: value, id: 7 }], { codec: 'null' });
    const options = { readerSchema: reader };
    assert.equal([...readAvro(data, options).records][0].key, 7n);
    assert.equal((await Array.fromAsync(streamAvro(data, options)))[0].key, 7n);

    // Replace only the first field, preserving the one-byte id and 16-byte sync marker.
    data.set(invalid, data.length - 16 - 1 - invalid.length);
    const expected = { icebergCode: 'CORRUPT_DATA', message };
    for (const config of [{}, options]) {
      assert.throws(() => [...readAvro(data, config).records], expected);
      await assert.rejects(Array.fromAsync(streamAvro(data, config)), expected);
    }
  });
}

function arrayFile(items, payload) {
  const field = { name: 'old', type: { type: 'array', items } };
  const schema = { ...writer, fields: [field, writer.fields[0]] };
  const header = writeAvro(schema, [], { codec: 'null' });
  // One uncompressed record with a one-byte length, followed by the sync marker.
  assert.ok(payload.length < 64);
  return Buffer.concat([
    header, Buffer.from([2, payload.length * 2, ...payload]), header.subarray(-16),
  ]);
}

test('projects past fixed-width arrays and charges all blocks to the item limit', async () => {
  const options = { readerSchema: reader, readLimits: { avroCollectionItems: 3 } };
  for (const [items, width] of [
    ['float', 4], ['double', 8], ['null', 0], [{ type: 'fixed', name: 'Key', size: 3 }, 3],
  ]) {
    // A sized block of two, an ordinary block of one, the terminator and id 7.
    const payload = [3, width * 4, ...Buffer.alloc(width * 2), 2, ...Buffer.alloc(width), 0, 14];
    const data = arrayFile(items, payload);
    assert.equal([...readAvro(data, options).records][0].key, 7n);
    assert.equal((await Array.fromAsync(streamAvro(data, options)))[0].key, 7n);

    const limited = { ...options, readLimits: { avroCollectionItems: 2 } };
    const exceeded = { name: 'AvroReadLimitError', actual: 3, limit: 2 };
    assert.throws(() => [...readAvro(data, limited).records], exceeded);
    await assert.rejects(Array.fromAsync(streamAvro(data, limited)), exceeded);

    payload[1] += 2; // Advertise one extra byte for the first block.
    const malformed = arrayFile(items, payload);
    const invalid = { icebergCode: 'CORRUPT_DATA', message: 'Invalid Avro collection block size' };
    assert.throws(() => [...readAvro(malformed, options).records], invalid);
    await assert.rejects(Array.fromAsync(streamAvro(malformed, options)), invalid);
  }
});

test('validates very large skipped arrays without losing precision or reading past the payload', async () => {
  const options = { readerSchema: reader, readLimits: { avroCollectionItems: Number.MAX_SAFE_INTEGER } };
  for (const items of ['null', 'double']) {
    const count = items === 'null' ? 1_000_000n : BigInt(Number.MAX_SAFE_INTEGER);
    const data = arrayFile(items, [...compileAvroDatum('long').encode(count), 0, 14]);
    if (items === 'null') {
      assert.equal([...readAvro(data, options).records][0].key, 7n);
      assert.equal((await Array.fromAsync(streamAvro(data, options)))[0].key, 7n);
    } else {
      const truncated = { icebergCode: 'CORRUPT_DATA', message: 'Truncated Avro record' };
      assert.throws(() => [...readAvro(data, options).records], truncated);
      await assert.rejects(Array.fromAsync(streamAvro(data, options)), truncated);
    }
  }
});

test('reports the same malformed float blocks with and without projection', async () => {
  for (const [payload, message] of [
    [[1, 6, 0, 0, 0, 0, 0, 14], 'Invalid Avro collection block size'],
    [[1, 10, 0, 0, 0, 0, 0, 14], 'Invalid Avro collection block size'],
    [[1, 6, 0, 0, 14], 'Truncated Avro record'],
  ]) {
    const data = arrayFile('float', payload);
    const expected = { icebergCode: 'CORRUPT_DATA', message };
    for (const options of [{}, { readerSchema: reader }]) {
      assert.throws(() => [...readAvro(data, options).records], expected);
      await assert.rejects(Array.fromAsync(streamAvro(data, options)), expected);
    }
  }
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

test('matches union defaults by JSON type before accepting string-encoded longs', async () => {
  const sku = ['long', 'string'];
  const schema = {
    ...writer,
    fields: [
      { name: 'sku', type: sku, default: '00123' },
      { name: 'count', type: sku, default: 123 },
      { name: 'exact', type: ['null', 'long'], default: '-9007199254740993' },
      { name: 'codes', type: { type: 'array', items: sku }, default: ['01', 2] },
      { name: 'lookup', type: { type: 'map', values: sku }, default: { a: '03', b: 4 } },
      { name: 'label', type: ['long', 'bytes', 'string'], default: '05' },
    ],
  };
  const expected = {
    sku: '00123', count: 123n, exact: -9007199254740993n, codes: ['01', 2n],
    lookup: { a: '03', b: 4n }, label: Buffer.from('05'),
  };
  const datum = compileAvroDatum(schema);
  assert.deepEqual({ ...datum.decode(datum.encode({})) }, expected);
  for (const [data, options] of [[bytes, { readerSchema: schema }], [writeAvro(schema, [{}]), {}]]) {
    const file = readAvro(data, options);
    const streamed = await Array.fromAsync(streamAvro(data, options));
    for (const row of [...file.records, ...streamed]) assert.deepEqual({ ...row }, expected);
  }
});

test('matches the complete nested default before choosing a record union branch', async () => {
  const branch = (name, type) => ({
    type: 'record', name,
    fields: [{ name: 'ids', type: { type: 'array', items: ['null', type] } }],
  });
  const readerSchema = {
    ...writer,
    fields: [{
      name: 'order', type: [branch('Numeric', 'long'), branch('Text', 'string')],
      default: { ids: [null, '00123'] },
    }],
  };
  const file = readAvro(bytes, { readerSchema });
  const streamed = await Array.fromAsync(streamAvro(source, { readerSchema }));
  for (const { order } of [...file.records, ...streamed]) {
    assert.deepEqual(Object.keys(order), ['Text']);
    assert.deepEqual(order.Text.ids, [null, '00123']);
  }
});

test('resolves record, enum and fixed names across namespace changes', async () => {
  const schema = {
    type: 'record', namespace: 'v1', name: 'Order',
    fields: [
      { name: 'status', type: { type: 'enum', name: 'Status', symbols: ['NEW'] } },
      { name: 'id', type: { type: 'fixed', name: 'Id', size: 2 } },
      { name: 'next', type: ['null', 'Order'] },
    ],
  };
  const id = Buffer.from('01');
  const data = writeAvro(schema, [{ id, status: 'NEW', next: { id, status: 'NEW', next: null } }]);
  const readerSchema = { ...schema, namespace: 'v2' };
  const file = readAvro(data, { readerSchema });
  const streamed = await Array.fromAsync(streamAvro(data, { readerSchema }));
  for (const row of [...file.records, ...streamed]) {
    assert.equal(row.status, 'NEW');
    assert.deepEqual(row.id, id);
    assert.deepEqual({ ...row.next }, { id, status: 'NEW', next: null });
  }
  for (const incompatible of [
    { ...readerSchema, name: 'Other', fields: [] },
    { ...readerSchema, fields: [{ name: 'id', type: { type: 'fixed', name: 'Id', size: 3 } }] },
  ]) {
    assert.throws(() => readAvro(data, { readerSchema: incompatible }), /Cannot resolve/);
    await assert.rejects(Array.fromAsync(streamAvro(data, { readerSchema: incompatible })), /Cannot resolve/);
  }
});

test('preserves distinct union branches with the same unqualified name', async () => {
  const item = (name) => ({ type: 'record', name, fields: [{ name: 'id', type: 'int' }] });
  const schema = [item('a.Item'), item('b.Item')];
  const data = writeAvro(schema, [{ 'a.Item': { id: 1 } }, { 'b.Item': { id: 2 } }]);
  for (const first of [item('a.Item'), { ...item('new.Purchase'), aliases: ['a.Item'] }]) {
    const readerSchema = [item('b.Item'), first];
    const file = readAvro(data, { readerSchema });
    const streamed = await Array.fromAsync(streamAvro(data, { readerSchema }));
    for (const rows of [[...file.records], streamed]) {
      assert.equal(rows[0][first.name].id, 1);
      assert.equal(rows[1]['b.Item'].id, 2);
    }
  }
});

test('bytes and fixed defaults map code points exactly without truncating Unicode', async () => {
  for (const type of ['bytes', { type: 'fixed', name: 'Pair', size: 2 }]) {
    const schema = (value) => ({
      ...reader, fields: [{ name: 'extra', type, default: value }],
    });
    const options = { readerSchema: schema('\u0000\u00ff') };
    assert.deepEqual([...Array.from(readAvro(bytes, options).records)[0].extra], [0, 255]);

    const invalid = schema('a\u0100');
    const expected = { icebergCode: 'INVALID_ARGUMENT' };
    assert.throws(() => writeAvro(invalid, [{}]), expected);
    assert.throws(() => readAvro(bytes, { readerSchema: invalid }), expected);
    await assert.rejects(Array.fromAsync(streamAvro(bytes, { readerSchema: invalid })), expected);
  }
  const readerSchema = {
    ...reader, fields: [{ name: 'extra', type: ['bytes', 'string'], default: '🌍' }],
  };
  assert.equal([...readAvro(bytes, { readerSchema }).records][0].extra, '🌍');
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
