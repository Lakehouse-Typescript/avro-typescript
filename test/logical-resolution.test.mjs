import assert from 'node:assert/strict';
import test from 'node:test';
import * as node from '../dist/index.js';
import * as browser from '../dist/browser.js';

const local = { type: 'long', logicalType: 'local-timestamp-micros' };
const instant = { type: 'long', logicalType: 'timestamp-millis' };
const order = field => ({
  type: 'record', name: 'Order',
  fields: [{ name: 'id', type: 'long' }, { name: 'placed', type: ['null', field], default: null }],
});

for (const [runtime, { compileAvroDatum, readAvro, streamAvro, writeAvro }] of [['Node', node], ['browser', browser]]) {
  test(runtime + ' checks time units and local timestamps before reading a CDC field', async () => {
    const original = order(local);
    const target = order(instant);
    target.fields[1].name = 'created';
    target.fields[1].aliases = ['placed'];
    const options = { readerSchema: target, strictLogicalTypes: true };
    const error = { icebergCode: 'INVALID_ARGUMENT', message: /local-timestamp-micros.*timestamp-millis/ };
    const data = writeAvro(original, [{ id: 7n, placed: -123456n }]);
    assert.throws(() => compileAvroDatum(original, options), error);
    assert.throws(() => readAvro(data, options), error);
    await assert.rejects(Array.fromAsync(streamAvro(data, options)), error);
    let released = false;
    async function* chunks() {
      try {
        yield data.subarray(0, 8);
        yield data.subarray(8);
      } finally {
        released = true;
      }
    }
    await assert.rejects(Array.fromAsync(streamAvro(chunks(), options)), error);
    assert.equal(released, true);
    const { records } = readAvro(data, { readerSchema: target });
    assert.equal([...records][0].created, -123456n);
    const projected = { type: 'record', name: 'Order', fields: [target.fields[0]] };
    const [row] = await Array.fromAsync(streamAvro(data, { ...options, readerSchema: projected }));
    assert.deepEqual({ ...row }, { id: 7n });
  });

  test(runtime + ' compares resolved fields through arrays, maps and named fixed types', () => {
    const array = type => ({ type: 'array', items: { type: 'map', values: type } });
    const strict = readerSchema => ({ readerSchema, strictLogicalTypes: true });
    for (const [from, to] of [
      [local, { type: 'long', logicalType: 'local-timestamp-millis' }],
      [local, { type: 'long', logicalType: 'timestamp-micros' }],
      [local, { type: 'long', logicalType: 'time-micros' }],
      [{ type: 'int', logicalType: 'date' }, { type: 'int', logicalType: 'time-millis' }],
      [{ type: 'int', logicalType: 'time-millis' }, { type: 'long', logicalType: 'time-micros' }],
      [{ type: 'bytes', logicalType: 'decimal', precision: 8, scale: 2 }, { type: 'bytes', logicalType: 'big-decimal' }],
      [{ type: 'fixed', name: 'F', size: 16, logicalType: 'uuid' },
        { type: 'fixed', name: 'F', size: 16, logicalType: 'decimal', precision: 18 }],
    ]) {
      assert.throws(() => compileAvroDatum(array(from), strict(array(to))), /Cannot resolve/);
    }
    for (const target of [local, 'long', { type: 'long', logicalType: 'date' }, { type: 'long', logicalType: 'custom' }]) {
      const datum = compileAvroDatum(local, strict(target));
      assert.equal(datum.decode(datum.encode(-123456n)), -123456n);
    }
    const fixed = { type: 'fixed', name: 'F', size: 12, logicalType: 'duration' };
    const invalid = { ...fixed, logicalType: 'uuid' };
    const datum = compileAvroDatum(fixed, strict(invalid));
    assert.equal(datum.decode(datum.encode(new Uint8Array(12))).length, 12);
  });

  test(runtime + ' validates the logical type option consistently', async () => {
    const options = { strictLogicalTypes: 'yes' };
    const data = writeAvro('long', [12n]);
    assert.throws(() => compileAvroDatum('long', options), /strictLogicalTypes/);
    assert.throws(() => readAvro(data, options), /strictLogicalTypes/);
    await assert.rejects(Array.fromAsync(streamAvro(data, options)), /strictLogicalTypes/);
  });
}
