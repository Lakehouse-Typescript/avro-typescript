import assert from 'node:assert/strict';
import test from 'node:test';
import { compileAvroDatum } from '../dist/index.js';

test('encodes maps from objects and JavaScript Maps', () => {
  const datum = compileAvroDatum({
    type: 'record',
    name: 'Item',
    fields: [{ name: 'labels', type: ['null', { type: 'map', values: 'string' }] }],
  });
  const labels = new Map([['region', 'Berlin'], ['__proto__', 'value']]);
  const expected = Object.fromEntries(labels);
  assert.deepEqual({ ...datum.decode(datum.encode({ labels })) }, { labels: expected });
  assert.deepEqual(datum.encode({ labels }), datum.encode({ labels: expected }));
  assert.throws(() => datum.encode({ labels: new Map([[1, 'value']]) }));
  assert.throws(() => datum.encode({ labels: new Set(['value']) }));
});
