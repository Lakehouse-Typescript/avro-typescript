import assert from 'node:assert/strict';
import test from 'node:test';
import {
  AvroReadLimitError, AvroRecordError, isAvroReadLimitError, readAvro, streamAvro, validateAvroReadLimits, writeAvro,
} from 'avro-type';

const unused = { size: 1024, readRange: assert.fail };

test('readers and the standalone validator check nested budgets before input', async () => {
  const limits = Object.freeze({ avroBlockRecords: 2, avroStoredBlockBytes: undefined });
  for (const valid of [undefined, {}, limits, { avroDecodedBlockBytes: Number.MAX_SAFE_INTEGER }]) {
    assert.equal(validateAvroReadLimits(valid), undefined);
  }
  for (const readLimits of [
    null, [], true, 5, '100', { avroBlockRecord: 1 }, { maxHeaderBytes: 1 },
    { avroStoredBlockBytes: 0 }, { avroDecodedBlockBytes: -1 }, { avroBlockRecords: 1.1 },
    { avroCollectionItems: '100' }, { avroCollectionItems: 2 ** 53 }, { avroCollectionItems: NaN },
  ]) {
    const invalid = { icebergCode: 'INVALID_ARGUMENT' };
    assert.throws(() => validateAvroReadLimits(readLimits), invalid);
    assert.throws(() => readAvro(new Uint8Array(), { readLimits }), invalid);
    await assert.rejects(streamAvro(unused, { readLimits }).next(), invalid);
  }
  assert.throws(() => validateAvroReadLimits({ avroBlockRecord: 1 }), /avroBlockRecord/);
});

test('each built-in resource identifies the option that controls it', async () => {
  const bytes = writeAvro({ type: 'array', items: 'int' }, [[1, 2], [3]], { codec: 'null' });
  for (const [limitName, resource] of [
    ['maxHeaderBytes', 'Avro header size'],
    ['avroStoredBlockBytes', 'Avro stored block size'],
    ['avroDecodedBlockBytes', 'Avro decoded block size'],
    ['avroBlockRecords', 'Avro block record count'],
    ['avroCollectionItems', 'Avro collection item'],
  ]) {
    const options = limitName === 'maxHeaderBytes' ? { maxHeaderBytes: 1 } : { readLimits: { [limitName]: 1 } };
    const matches = error => isAvroReadLimitError(error, resource) && error.limitName === limitName;
    assert.throws(() => [...readAvro(bytes, options).records], matches);
    await assert.rejects(streamAvro(bytes, options).next(), matches);
  }
  const custom = new AvroReadLimitError('custom budget', 10, 9, 'rows');
  assert.equal(custom.limitName, undefined);
  assert.ok(isAvroReadLimitError(custom, 'custom budget'));
});

test('invalid record decoder options are rejected before reading the header', async () => {
  for (const decodeRecord of [false, null, 0, 'decode', {}, []]) {
    const invalid = { icebergCode: 'INVALID_ARGUMENT', message: /decodeRecord/ };
    assert.throws(() => readAvro(new Uint8Array(), { decodeRecord }), invalid);
    await assert.rejects(streamAvro(unused, { decodeRecord }).next(), invalid);
  }
});

test('buffered decoders stay synchronous while stream decoders await each record', async () => {
  const bytes = writeAvro('int', [1, 2]);
  const decodeRecord = (row, index) => index === 0 ? row : Promise.resolve(row * 2);
  const rows = readAvro(bytes, { decodeRecord }).records[Symbol.iterator]();
  assert.equal(rows.next().value, 1);
  assert.throws(() => rows.next(), error => {
    assert.ok(error instanceof AvroRecordError);
    assert.equal(error.index, 1);
    assert.ok(error.cause instanceof TypeError);
    assert.match(error.cause.message, /streamAvro/);
    return true;
  });
  assert.deepEqual(await Array.fromAsync(streamAvro(bytes, { decodeRecord })), [1, 4]);
  const failure = new Error('decoder failed');
  const rejected = { decodeRecord: async () => { throw failure; } };
  assert.throws(() => [...readAvro(bytes, rejected).records], AvroRecordError);
  await assert.rejects(streamAvro(bytes, rejected).next(), error =>
    error instanceof AvroRecordError && error.index === 0 && error.cause === failure);
  const record = JSON.parse('{"then":"a regular data field"}');
  const decoded = readAvro(bytes, { decodeRecord: () => record });
  assert.deepEqual([...decoded.records], [record, record]);
});

test('stream decoders preserve the order of mixed synchronous and promised results', async () => {
  const bytes = writeAvro('int', [1, 2]);
  const rows = streamAvro(bytes, { decodeRecord: (_, i) => i ? 10 : Promise.resolve('first') });
  assert.deepEqual(await Array.fromAsync(rows), ['first', 10]);
});
