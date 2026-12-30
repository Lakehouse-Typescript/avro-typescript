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

  test(runtime + ' plain records decode directly at every depth with fresh fields and named defaults', () => {
    const item = { type: 'record', name: 'Line', fields: [
      { name: 'id', type: 'long' },
      { name: '__proto__', type: 'string' },
      { name: 'constructor', type: 'string' },
      { name: 'toString', type: 'string' },
    ] };
    const schema = { type: 'record', name: 'Order', fields: [
      { name: 'lines', type: { type: 'array', items: item } },
      { name: 'byName', type: { type: 'map', values: 'Line' } },
      { name: 'extra', type: ['null', 'Line'] },
    ] };
    const line = { id: -9223372036854775808n, ['__proto__']: 'cold', constructor: 'c', toString: 'text' };
    const value = { lines: [line], byName: { ['__proto__']: line }, extra: line };
    const named = compileAvroDatum(schema);
    const plain = compileAvroDatum(schema, { plainRecords: true });
    const bytes = named.encode(value);
    assert.deepEqual([...plain.encode(value)], [...bytes]);
    const source = Uint8Array.of(0xff, ...bytes, 0xff).subarray(1, -1);
    const output = plain.decode(source);
    assert.deepEqual(output, value);
    assert.equal(Object.getPrototypeOf(output.extra), Object.prototype);
    assert.equal(named.decode(bytes).constructor.name, 'Order');
    output.lines[0].id = 2n;
    assert.deepEqual(output.extra, line);
    assert.deepEqual(plain.decode(source), value);
    assert.throws(() => compileAvroDatum(schema, { plainRecords: 'yes' }), /plainRecords/);
  });

  test(runtime + ' plain records retain reader aliases, record defaults and recursive references', () => {
    const source = { type: 'record', name: 'Link', fields: [
      { name: 'count', type: 'int' }, { name: 'next', type: ['null', 'Link'] },
    ] };
    const target = { type: 'record', name: 'Link', fields: [
      { name: 'child', type: ['null', 'Link'], aliases: ['next'] },
      { name: 'qty', type: 'long', aliases: ['count'] },
      { name: 'flags', type: { type: 'record', name: 'Flags', fields: [
        { name: 'active', type: 'boolean' },
      ] }, default: { active: true } },
    ] };
    const codec = compileAvroDatum(source, { readerSchema: target, plainRecords: true });
    const bytes = codec.encode({ count: 1, next: { count: 2, next: null } });
    const expected = { child: { child: null, qty: 2n, flags: { active: true } }, qty: 1n, flags: { active: true } };
    const row = codec.decode(bytes);
    assert.deepEqual(row, expected);
    assert.deepEqual(Object.keys(row), ['child', 'qty', 'flags']);
    row.child.flags.active = false;
    assert.equal(row.flags.active, true);
    assert.deepEqual(codec.decode(bytes), expected);
    const direct = compileAvroDatum(source, { plainRecords: true });
    assert.deepEqual(direct.decode(bytes), { count: 1, next: { count: 2, next: null } });
  });

  test(runtime + ' plain records preserve ambiguous union tags and the named record mode', () => {
    const schema = ['East', 'West'].map(name => ({
      type: 'record', name, fields: [{ name: 'id', type: 'long' }],
    }));
    const named = compileAvroDatum(schema, { plainRecords: false });
    const plain = compileAvroDatum(schema, { plainRecords: true });
    for (const branch of ['East', 'West']) {
      const bytes = plain.encode({ [branch]: { id: 9007199254740993n } });
      assert.equal(named.decode(bytes)[branch].constructor.name, branch);
      const value = plain.decode(bytes);
      assert.deepEqual(value[branch], { id: 9007199254740993n });
      assert.equal(value.unwrap(), value[branch]);
      assert.deepEqual([...plain.encode(value)], [...bytes]);
    }
  });

}
