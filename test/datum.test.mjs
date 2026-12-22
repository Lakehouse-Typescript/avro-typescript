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
