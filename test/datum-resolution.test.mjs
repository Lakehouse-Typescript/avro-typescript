import assert from 'node:assert/strict';
import test from 'node:test';
import * as node from '../dist/index.js';
import * as browser from '../dist/browser.js';

const writer = {
  type: 'record', name: 'Order',
  fields: [
    { name: 'id', type: 'int' },
    { name: 'amount', type: 'int' },
    { name: 'note', type: 'string' },
  ],
};
const readerSchema = {
  type: 'record', name: 'Order',
  fields: [
    { name: 'amount', type: 'long' },
    { name: 'orderId', aliases: ['id'], type: 'int' },
    { name: 'tags', type: { type: 'array', items: 'string' }, default: ['new'] },
  ],
};

for (const [runtime, { compileAvroDatum }] of [['Node', node], ['browser', browser]]) {
  test(runtime + ' resolves raw messages in reader order and encodes in writer order', () => {
    const original = { id: 2, amount: 500, note: '€' };
    // Apache Avro 1.12.2 GenericDatumWriter, with one padding byte on each side.
    const padded = Uint8Array.of(0xff, 4, 0xe8, 7, 6, 0xe2, 0x82, 0xac, 0xff);
    const bytes = padded.subarray(1, -1);
    const datum = compileAvroDatum(writer, { readerSchema });
    assert.deepEqual([...datum.encode(original)], [...bytes]);
    assert.deepEqual({ ...compileAvroDatum(writer).decode(bytes) }, original);
    const order = datum.decode(bytes);
    assert.deepEqual(Object.keys(order), ['amount', 'orderId', 'tags']);
    assert.deepEqual({ ...order }, { amount: 500n, orderId: 2, tags: ['new'] });
    order.tags.push('edited');
    assert.deepEqual(datum.decode(bytes).tags, ['new']);

    assert.throws(() => datum.decode(bytes.subarray(0, -1)), /Truncated Avro record/);
    assert.throws(() => datum.decode(padded.subarray(1)), /Unexpected data after Avro datum/);
    const malformed = bytes.slice();
    malformed[malformed.length - 1] = 0xff;
    assert.throws(() => datum.decode(malformed), /UTF-8/);
  });

  test(runtime + ' compiles the schema pair once and resolves recursive fields', () => {
    const chain = (type) => ({
      type: 'record', name: 'Link',
      fields: [{ name: 'value', type }, { name: 'next', type: ['null', 'Link'] }],
    });
    const source = chain('int');
    const target = chain('long');
    const datum = compileAvroDatum(source, { readerSchema: target });
    source.fields.length = target.fields.length = 0;
    const row = datum.decode(datum.encode({ value: 1, next: { value: 2, next: null } }));
    assert.equal(row.value, 1n);
    assert.deepEqual({ ...row.next }, { value: 2n, next: null });
  });

  test(runtime + ' checks schema compatibility at compilation and selected branches at decode', () => {
    const required = { ...readerSchema, fields: [{ name: 'missing', type: 'int' }] };
    assert.throws(() => compileAvroDatum(writer, { readerSchema: required }), /Cannot resolve/);
    const decimal = { type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 };
    assert.throws(() => compileAvroDatum(decimal, { readerSchema: { ...decimal, scale: 3 } }), /Cannot resolve/);
    const datum = compileAvroDatum(['int', 'string'], { readerSchema: 'long' });
    assert.throws(() => datum.decode(datum.encode('text')), /Invalid Avro union branch/);
    assert.equal(datum.decode(datum.encode(7)), 7n);
  });
}
