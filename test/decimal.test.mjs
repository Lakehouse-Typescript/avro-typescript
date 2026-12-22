import assert from 'node:assert/strict';
import test from 'node:test';
import {
  compileAvroDatum, decodeAvroDecimal, encodeAvroDecimal,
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
