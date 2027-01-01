import assert from 'node:assert/strict';
import test from 'node:test';
import { compileAvroDatum } from '../dist/index.js';

test('compiles and reuses a schema for individual binary datums', () => {
  const datum = compileAvroDatum({
    type: 'record',
    name: 'Item',
    fields: [{ name: 'id', type: 'long' }, { name: 'name', type: 'string' }],
  });
  const value = { id: 9007199254740997n, name: 'item' };
  const bytes = datum.encode(value);
  const padded = new Uint8Array(bytes.length + 2);
  padded.set(bytes, 1);
  assert.deepEqual({ ...datum.decode(padded.subarray(1, -1)) }, value);
  assert.throws(() => datum.decode(padded.subarray(1)));
  assert.throws(() => datum.decode(bytes.subarray(0, -1)));
  assert.deepEqual({ ...datum.decode(datum.encode(value)) }, value);
});

test('encodes numeric array views in order with item validation and binary union precedence', () => {
  for (const [items, input] of [
    ['double', Float64Array.of(9, 1.25, -0, -2.5, 9).subarray(1, -1)],
    ['int', Int32Array.of(-2147483648, 0, 2147483647)],
    ['long', BigInt64Array.of(-9223372036854775808n, 9007199254740993n)],
    ['int', Uint8Array.of(2, 255)],
    ['float', new Float32Array()],
  ]) {
    const datum = compileAvroDatum(['null', { type: 'array', items }]);
    const encoded = datum.encode(input);
    assert.deepEqual(encoded, datum.encode([...input]));
    assert.deepEqual(datum.decode(encoded), [...input]);
  }
  const ints = compileAvroDatum({ type: 'array', items: 'int' });
  assert.throws(() => ints.encode(new DataView(new ArrayBuffer(4))), /array/);
  assert.throws(() => ints.encode(Float64Array.of(1.5)), /int/);
  assert.throws(() => ints.encode(BigInt64Array.of(2n)), /int/);
  const union = compileAvroDatum([{ type: 'array', items: 'int' }, 'bytes']);
  const bytes = Uint8Array.of(7, 8);
  assert.deepEqual([...union.encode(bytes)], [2, 4, 7, 8]);
  assert.deepEqual(union.decode(union.encode(Int16Array.of(7, 8))), [7, 8]);
});

test('encodes the declared array length even when reading an item mutates the array', () => {
  const datum = compileAvroDatum({ type: 'array', items: 'int' });
  const growing = [1, 2];
  Object.defineProperty(growing, 0, {
    get() {
      growing.push(3);
      return 1;
    },
  });
  assert.deepEqual(datum.decode(datum.encode(growing)), [1, 2]);

  const shrinking = [1, 2];
  Object.defineProperty(shrinking, 0, {
    get() {
      shrinking.pop();
      return 1;
    },
  });
  assert.throws(() => datum.encode(shrinking), /Invalid Avro int/);
});

test('validates the schema when compiling a datum', () => {
  assert.throws(() => compileAvroDatum({ type: 'record', name: 'Broken' }));
});

test('bytes and fixed defaults only accept characters that fit in one byte', () => {
  const compile = (type, value) => compileAvroDatum({
    type: 'record', name: 'Row', fields: [{ name: 'data', type, default: value }],
  });
  for (const type of ['bytes', { type: 'fixed', name: 'Pair', size: 2 }]) {
    const datum = compile(type, '\u0000\u00ff');
    assert.deepEqual([...datum.decode(datum.encode({})).data], [0, 255]);
    assert.throws(() => compile(type, 'a\u0100'), { icebergCode: 'INVALID_ARGUMENT' });
  }

  const union = compile(['bytes', 'string'], '\u0100');
  assert.equal(union.decode(union.encode({})).data, '\u0100');
});

test('reads multibyte lengths without narrowing malformed or oversized values', () => {
  const strings = compileAvroDatum('string');
  const longs = compileAvroDatum('long');
  for (const length of [63, 64, 8191, 8192]) {
    const value = 'x'.repeat(length);
    assert.equal(strings.decode(strings.encode(value)), value);
  }
  assert.throws(() => strings.decode(Uint8Array.of(0x80)), /Truncated Avro record/);
  assert.throws(() => strings.decode(longs.encode(1n << 32n)), /Truncated Avro record/);
  assert.throws(() => strings.decode(longs.encode(1n << 53n)), /Invalid Avro length/);
  assert.throws(() => strings.decode(new Uint8Array(10).fill(0xff)), /Invalid Avro long/);
});

test('encodes signed longs exactly at every varint width change', () => {
  const datum = compileAvroDatum('long');
  for (const shift of [6n, 13n, 20n, 27n, 31n, 34n, 41n, 48n, 53n, 55n, 62n, 63n]) {
    const edge = 1n << shift;
    for (const value of [edge - 1n, edge, -edge, -edge - 1n]) {
      if (BigInt.asIntN(64, value) !== value) {
        assert.throws(() => datum.encode(value), /Invalid Avro long/);
        continue;
      }
      let bits = value < 0n ? -2n * value - 1n : 2n * value;
      const expected = [];
      while (bits >= 128n) {
        expected.push(Number(bits % 128n) + 128);
        bits /= 128n;
      }
      expected.push(Number(bits));
      const encoded = datum.encode(value);
      assert.deepEqual([...encoded], expected);
      assert.equal(datum.decode(encoded), value);
    }
  }
});

test('wide longs preserve mixed high and low groups across writer growth', () => {
  const array = compileAvroDatum({ type: 'array', items: 'long' });
  const values = [];
  for (const shift of [31n, 34n, 41n, 48n, 55n, 62n]) {
    for (const low of [1n, 0x1234567n, 0x7ffffffn]) {
      const value = (1n << shift) | low;
      values.push(value, -value, ~value);
    }
  }
  const expected = [values.length * 2];
  for (const value of values) {
    let bits = (value << 1n) ^ (value >> 63n);
    while (bits >= 128n) {
      expected.push(Number(bits & 127n) | 128);
      bits >>= 7n;
    }
    expected.push(Number(bits));
  }
  expected.push(0);
  const encoded = array.encode(values);
  assert.deepEqual([...encoded], expected);
  assert.deepEqual(array.decode(encoded), values);
});

test('frozen reader schemas determine the names and physical types of decoded values', () => {
  const writerSchema = Object.freeze({
    type: 'record', name: 'Event', fields: Object.freeze([{ name: 'id', type: 'int' }]),
  });
  const readerSchema = Object.freeze({
    type: 'record', name: 'Event', fields: Object.freeze([
      { name: 'code', aliases: Object.freeze(['id']), type: 'long' },
      { name: 'note', type: Object.freeze(['null', 'string']), default: null },
    ]),
  });
  const codec = compileAvroDatum(writerSchema, { readerSchema });
  assert.deepEqual({ ...codec.decode(codec.encode({ id: 2 })) }, { code: 2n, note: null });
});

test('floating-point vectors respect view boundaries, item widths and collection limits', () => {
  for (const [items, Type] of [['float', Float32Array], ['double', Float64Array]]) {
    const datum = compileAvroDatum({ type: 'array', items });
    const vector = Type.of(123, -0, 0, NaN, Infinity, -Infinity, 1 / 3, 456).subarray(1, -1);
    const expected = [...vector];
    const bytes = datum.encode(vector);
    assert.deepEqual(bytes, datum.encode(expected));
    vector.fill(0);
    assert.deepEqual(datum.decode(bytes), expected);
    assert.throws(() => datum.encode(new Type(1_000_001)), /collection/i);
  }
  const floats = compileAvroDatum({ type: 'array', items: 'float' });
  assert.deepEqual(floats.encode(Float64Array.of(1 / 3, 1e40)), floats.encode([1 / 3, 1e40]));
});

test('floating-point blocks handle unaligned views, negative counts and truncation', () => {
  for (const [items, Type] of [['float', Float32Array], ['double', Float64Array]]) {
    const datum = compileAvroDatum({ type: 'array', items });
    const vector = Type.from({ length: 20 }, (_, i) => i / 3);
    const block = datum.encode(vector).subarray(1, -1);
    const size = block.length * 2;
    const prefix = Buffer.of(39, (size & 127) | 128, size >> 7);
    const wire = Buffer.concat([Buffer.of(1, 2), prefix, block, Buffer.of(40), block, Buffer.of(0)]);
    assert.deepEqual(datum.decode(wire.subarray(2)), [...vector, ...vector]);
    assert.throws(() => datum.decode(wire.subarray(2, -2)));
    wire[3] -= 2;
    assert.throws(() => datum.decode(wire.subarray(2)), /block size/i);
  }
});
