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

test('validates the schema when compiling a datum', () => {
  assert.throws(() => compileAvroDatum({ type: 'record', name: 'Broken' }));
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
