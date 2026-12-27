import assert from 'node:assert/strict';
import test from 'node:test';
import {
  compileAvroDatum, decodeAvroDecimal, encodeAvroDecimal,
  readAvro, streamAvro, writeAvro,
} from '../dist/index.js';

test('encodes signed decimals with minimal and fixed-width bytes', () => {
  const options = { precision: 6, scale: 2 };
  for (const [value, expected, canonical] of [
    ['0', [0], '0.00'],
    ['1.27', [127], '1.27'],
    ['1.28', [0, 128], '1.28'],
    ['-1.28', [128], '-1.28'],
    ['-1.29', [255, 127], '-1.29'],
    ['+001.2300', [123], '1.23'],
    ['-9999.99', [240, 189, 193], '-9999.99'],
  ]) {
    const bytes = encodeAvroDecimal(value, options);
    assert.deepEqual([...bytes], expected);
    assert.equal(decodeAvroDecimal(bytes, options), canonical);
    const fixed = { ...options, fixedSize: 3 };
    const padded = encodeAvroDecimal(value, fixed);
    assert.equal(padded.length, 3);
    assert.equal(decodeAvroDecimal(padded, fixed), canonical);
  }
});

test('uses decimal bytes with compiled Avro datums', () => {
  const schema = { type: 'bytes', logicalType: 'decimal', precision: 20, scale: 4 };
  const datum = compileAvroDatum(schema);
  const value = '-1234567890123456.7890';
  const decoded = datum.decode(datum.encode(encodeAvroDecimal(value, schema)));
  assert.equal(decodeAvroDecimal(decoded, schema), value);
});

for (const storage of [{ type: 'bytes' }, { type: 'fixed', name: 'Amount', size: 4 }]) {
  test(`resolves ${storage.type} decimals only at the same precision and scale`, async () => {
    const schema = { ...storage, logicalType: 'decimal', precision: 8, scale: 2 };
    const amount = encodeAvroDecimal('12.34', { ...schema, fixedSize: storage.size });
    const data = writeAvro(schema, [amount]);
    for (const change of [{ scale: 0 }, { precision: 9 }]) {
      const options = { readerSchema: { ...schema, ...change } };
      const incompatible = { icebergCode: 'INVALID_ARGUMENT', message: /decimal\(8,2\)/ };
      assert.throws(() => readAvro(data, options), incompatible);
      await assert.rejects(Array.fromAsync(streamAvro(data, options)), incompatible);
    }

    for (const readerSchema of [schema, storage, { ...schema, scale: 9 }]) {
      const [value] = readAvro(data, { readerSchema }).records;
      assert.equal(decodeAvroDecimal(value, schema), '12.34');
    }
  });
}

test('defaults scale to zero and ignores invalid decimal annotations', () => {
  const storage = { type: 'fixed', name: 'Amount', size: 1 };
  const schema = { ...storage, logicalType: 'decimal', precision: 2 };
  const data = writeAvro(schema, [Uint8Array.of(42)]);
  for (const change of [{ scale: 0 }, { precision: 3 }, { precision: 0 }, { scale: -1 }]) {
    const readerSchema = { ...schema, ...change };
    const [value] = readAvro(data, { readerSchema }).records;
    assert.equal(decodeAvroDecimal(value, schema), '42');
  }
});

test('selects the matching fixed decimal branch in a reader union', () => {
  const schema = { type: 'fixed', name: 'Amount', size: 2, logicalType: 'decimal', precision: 4 };
  const data = writeAvro(schema, [Uint8Array.of(0, 42)]);
  const readerSchema = [
    { ...schema, name: 'Cents', aliases: ['Amount'], scale: 2 },
    schema,
  ];
  const [value] = readAvro(data, { readerSchema }).records;
  assert.equal(decodeAvroDecimal(value.Amount, schema), '42');
});

test('validates precision, scale and fixed sizes', () => {
  const options = { precision: 3, scale: 2 };
  for (const value of ['100.00', '0.001', 'NaN', '1e2', '', ' 1.2']) {
    assert.throws(() => encodeAvroDecimal(value, options), { icebergCode: 'INVALID_ARGUMENT' });
  }
  for (const invalid of [
    { precision: 0 }, { precision: 2, scale: 3 },
    { precision: 3, fixedSize: 1 }, { precision: 2, fixedSize: 1.5 },
  ]) {
    assert.throws(() => encodeAvroDecimal('1', invalid), { icebergCode: 'INVALID_ARGUMENT' });
  }
  assert.throws(() => decodeAvroDecimal(new Uint8Array(), options), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => decodeAvroDecimal(new Uint8Array([4, 0]), options), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => decodeAvroDecimal(new Uint8Array([1]), { ...options, fixedSize: 2 }),
    { icebergCode: 'CORRUPT_DATA' });
});
