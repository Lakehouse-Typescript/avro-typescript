import assert from 'node:assert/strict';
import test from 'node:test';
import { AvroReadLimitError, isAvroReadLimitError, readAvro, streamAvro, writeAvro } from '../dist/index.js';

const schema = {
  type: 'record',
  name: 'Event',
  fields: [
    { name: 'id', type: 'long' },
    { name: 'labels', type: { type: 'array', items: 'string' } },
    { name: 'note', type: ['null', 'string'] },
  ],
};

const records = [
  { id: 9223372036854775807n, labels: ['hello', '世界'], note: null },
  { id: -9223372036854775808n, labels: [], note: 'example' },
];

function rangeSource(bytes, ranges = [], lengthBased = false) {
  if (lengthBased) {
    return {
      size: bytes.length,
      async readRange(offset, length) {
        const end = offset + length;
        ranges.push([offset, end]);
        assert.ok(offset >= 0 && end <= bytes.length);
        return bytes.subarray(offset, end);
      },
    };
  }
  return {
    size: bytes.length,
    async read(start, end) {
      ranges.push([start, end]);
      assert.ok(start >= 0 && end <= bytes.length);
      return bytes.subarray(start, end);
    },
  };
}

for (const codec of ['null', 'deflate', 'snappy', 'zstandard']) {
  test(`round trips ${codec} and preserves signed 64-bit longs`, async () => {
    const bytes = writeAvro(schema, records, {
      codec, metadata: { source: 'example' },
    });
    const file = readAvro(bytes);
    assert.equal(file.codec, codec);
    assert.deepEqual(file.schema, schema);
    assert.equal(new TextDecoder().decode(file.metadata.source), 'example');
    const plain = (row) => ({ ...row });
    assert.deepEqual([...file.records].map(plain), records);
    const streamed = [];
    for await (const row of streamAvro(rangeSource(bytes))) streamed.push(plain(row));
    assert.deepEqual(streamed, records);
  });
}

test('reads an independently assembled container with omitted codec metadata', async () => {
  // Metadata map with one key, schema JSON "int", and a single block with -1.
  const sync = Buffer.alloc(16, 7);
  const fixture = Buffer.concat([
    Buffer.from([0x4f, 0x62, 0x6a, 1, 2, 22]),
    Buffer.from('avro.schema'),
    Buffer.from([10]),
    Buffer.from('"int"'),
    Buffer.from([0]), sync, Buffer.from([2, 2, 1]), sync,
  ]);
  assert.equal(readAvro(fixture).codec, 'null');
  assert.deepEqual([...readAvro(fixture).records], [-1]);
  assert.deepEqual(await Array.fromAsync(streamAvro(rangeSource(fixture))), [-1]);
});

test('streams blocks on demand and observes cancellation', async () => {
  const bytes = writeAvro('string', Array(900).fill('x'.repeat(1024)), {
    codec: 'null', metadata: { description: 'x'.repeat(2000) },
  });
  const ranges = [];
  const controller = new AbortController();
  const stream = streamAvro(rangeSource(bytes, ranges, true), { signal: controller.signal });
  assert.equal((await stream.next()).value.length, 1024);
  assert.ok(ranges.every(([, end]) => end < bytes.length));
  controller.abort();
  await assert.rejects(stream.next(), { name: 'AbortError' });
});

test('one request per large block includes the next prefix, even with a reusable buffer', async () => {
  const rows = ['a', 'b', 'c'].map(value => value.repeat(100_000));
  const bytes = writeAvro('string', rows, { codec: 'null' });
  const scratch = new Uint8Array(bytes.length);
  const requests = [];
  const source = {
    size: bytes.length,
    readRange(offset, length) {
      requests.push([offset, length]);
      scratch.set(bytes.subarray(offset, offset + length));
      return scratch.subarray(0, length);
    },
  };
  const stream = streamAvro(source);
  for (const [index, expected] of rows.entries()) {
    assert.equal((await stream.next()).value, expected);
    assert.equal(requests.length, index + 2);
  }
  assert.equal((await stream.next()).done, true);
  assert.equal(requests.at(-1)[0] + requests.at(-1)[1], bytes.length);
});

test('detects truncated blocks, bad sync markers, and range read errors', async () => {
  const bytes = writeAvro('int', [42]);
  const wrongSync = Uint8Array.from(bytes);
  wrongSync[wrongSync.length - 1] ^= 1;
  for (const [input, error] of [
    [bytes.subarray(0, -1), /Truncated Avro block/],
    [wrongSync, /Invalid Avro sync marker/],
  ]) {
    assert.throws(() => [...readAvro(input).records], error);
    await assert.rejects(Array.fromAsync(streamAvro(rangeSource(input))), error);
  }
  await assert.rejects(Array.fromAsync(streamAvro({
    size: bytes.length, async read() { return new Uint8Array(); },
  })), /short range/);
});

test('applies read limits before loading a block and supports empty files', async () => {
  const empty = writeAvro('long', []);
  assert.deepEqual([...readAvro(empty).records], []);
  assert.deepEqual(await Array.fromAsync(streamAvro(rangeSource(empty))), []);
  const bytes = writeAvro('string', ['x'.repeat(512)], { codec: 'null' });
  const limits = { readLimits: { avroStoredBlockBytes: 100 } };
  assert.throws(() => [...readAvro(bytes, limits).records], /stored block size limit/);
  await assert.rejects(Array.fromAsync(streamAvro(rangeSource(bytes), limits)), /stored block size limit/);
  await assert.rejects(Array.fromAsync(streamAvro(rangeSource(bytes), {
    maxHeaderBytes: 16,
  })), (error) => {
    assert.ok(error instanceof AvroReadLimitError);
    assert.equal(error.icebergCode, 'DATA_SIZE_LIMIT');
    assert.equal(error.actual, 17);
    assert.equal(error.limit, 16);
    assert.equal(error.unit, 'bytes');
    assert.match(error.message, /header size limit/);
    return true;
  });
});

test('buffered and streaming readers share an inclusive header budget', async () => {
  const bytes = writeAvro('int', [], { metadata: { note: 'x'.repeat(1024) } });
  const exact = { maxHeaderBytes: bytes.length };
  assert.deepEqual([...readAvro(bytes, exact).records], []);
  assert.deepEqual(await Array.fromAsync(streamAvro(rangeSource(bytes), exact)), []);
  const short = { maxHeaderBytes: bytes.length - 1 };
  const expected = {
    name: 'AvroReadLimitError', resource: 'Avro header size', unit: 'bytes',
    actual: bytes.length, limit: short.maxHeaderBytes, icebergCode: 'DATA_SIZE_LIMIT',
  };
  assert.throws(() => readAvro(bytes, short), expected);
  await assert.rejects(streamAvro(rangeSource(bytes), short).next(), expected);
  assert.throws(() => readAvro(bytes.subarray(0, -1), short), { icebergCode: 'CORRUPT_DATA' });
  assert.throws(() => readAvro(bytes, { maxHeaderBytes: 3 }), {
    name: 'AvroReadLimitError', resource: 'Avro header size', actual: 4, limit: 3,
  });
  for (const maxHeaderBytes of [null, 0, -1, 0.5, Infinity, NaN, 2 ** 53]) {
    const invalid = { icebergCode: 'INVALID_ARGUMENT', message: /maxHeaderBytes/ };
    assert.throws(() => readAvro(new Uint8Array(), { maxHeaderBytes }), invalid);
    const unused = { size: bytes.length, readRange: assert.fail };
    await assert.rejects(streamAvro(unused, { maxHeaderBytes }).next(), invalid);
  }
});

test('buffered reads retain their full input default while streams default to 1 MiB', async () => {
  const bytes = writeAvro('int', [], { metadata: { note: 'x'.repeat(1024 ** 2) } });
  assert.deepEqual([...readAvro(bytes).records], []);
  await assert.rejects(streamAvro(bytes).next(), {
    name: 'AvroReadLimitError', resource: 'Avro header size', limit: 1024 ** 2,
  });
  assert.deepEqual(await Array.fromAsync(streamAvro(bytes, { maxHeaderBytes: bytes.length })), []);
});

test('all codecs expose the decoded byte limit on both readers', async () => {
  for (const codec of ['null', 'deflate', 'snappy', 'zstandard']) {
    const bytes = writeAvro('int', [1, 2], { codec });
    const readLimits = { avroDecodedBlockBytes: 1 };
    const file = readAvro(bytes, { readLimits });
    function exceeded(error) {
      assert.ok(isAvroReadLimitError(error, 'Avro decoded block size'));
      assert.equal(error.icebergCode, 'DATA_SIZE_LIMIT');
      assert.equal(error.unit, 'bytes');
      assert.equal(error.actual, 2);
      assert.equal(error.limit, 1);
      if (codec === 'deflate' || codec === 'zstandard') {
        assert.equal(error.cause?.code, 'ERR_BUFFER_TOO_LARGE');
      }
      return true;
    }
    await assert.rejects(streamAvro(bytes, { readLimits }).next(), exceeded);
    readLimits.avroDecodedBlockBytes = 2;
    assert.throws(() => [...file.records], exceeded);
    assert.deepEqual([...readAvro(bytes, { readLimits }).records], [1, 2]);
  }
});

test('browser Zstandard counts all frames against the original block limit', async () => {
  const browser = await import('../dist/browser.js');
  const header = writeAvro('int', [], { codec: 'zstandard' });
  for (const flags of [[32, 1], [0, 0]]) {
    // One raw block holding the encoded int 1, with or without a declared frame size.
    const frame = Uint8Array.of(0x28, 0xb5, 0x2f, 0xfd, ...flags, 9, 0, 0, 2);
    const prefix = Uint8Array.of(4, 4 * frame.length);
    const bytes = Buffer.concat([header, prefix, frame, frame, header.subarray(-16)]);
    const read = avroDecodedBlockBytes =>
      [...browser.readAvro(bytes, { readLimits: { avroDecodedBlockBytes } }).records];
    assert.deepEqual(read(2), [1, 1]);
    assert.throws(() => read(1), error =>
      browser.isAvroReadLimitError(error, 'Avro decoded block size') &&
      BigInt(error.actual) === 2n && error.limit === 1);
  }
});

test('streams Avro from a source that reuses its buffer', async () => {
  const records = ['x'.repeat(2048)];
  for (const metadata of [{}, { description: 'd'.repeat(2048) }]) {
    const bytes = writeAvro('string', records, { codec: 'null', metadata });
    const scratch = new Uint8Array(bytes.length);
    const source = {
      size: bytes.length,
      async read(start, end) {
        scratch.set(bytes.subarray(start, end));
        return scratch.subarray(0, end - start);
      },
    };
    assert.deepEqual(await Array.fromAsync(streamAvro(source)), records);
  }
});

test('writes byte views for bytes, fixed, and binary unions', () => {
  const binary = new Uint8Array([99, 0, 255, 99]).subarray(1, 3);
  const fixed = { type: 'fixed', name: 'Pair', size: 2 };
  for (const schema of ['bytes', fixed, ['null', 'bytes'], ['null', fixed]]) {
    const [value] = readAvro(writeAvro(schema, [binary])).records;
    assert.deepEqual(Array.from(value), [0, 255]);
  }
  for (const [schema, value, key] of [
    [['bytes', fixed], { bytes: binary }, 'bytes'],
    [['bytes', fixed], { Pair: binary }, 'Pair'],
  ]) {
    const [record] = readAvro(writeAvro(schema, [value])).records;
    assert.deepEqual(Array.from(record[key]), [0, 255]);
  }
  assert.throws(() => writeAvro(fixed, [new Uint8Array(1)]), /fixed value/);
  assert.throws(() => writeAvro('bytes', [new Uint16Array(1)]), /Avro bytes/);
});

test('record validation stays lazy and carries the zero-based position and cause', async () => {
  const bytes = writeAvro(schema, records);
  const cause = new Error('expected a positive id');
  const decodeRecord = (row) => {
    if (row.id < 0n) throw cause;
    return row.id;
  };
  const failed = (e) => e.name === 'AvroRecordError' && e.index === 1 && e.cause === cause;
  const file = readAvro(bytes, { decodeRecord });
  for (let pass = 0; pass < 2; pass++) {
    const rows = file.records[Symbol.iterator]();
    assert.equal(rows.next().value, records[0].id);
    assert.throws(() => rows.next(), failed);
  }
  const stream = streamAvro(rangeSource(bytes), { decodeRecord: async (row) => decodeRecord(row) });
  assert.equal((await stream.next()).value, records[0].id);
  await assert.rejects(stream.next(), failed);
});

test('synchronous ranges and cancelled decoders preserve the caller signal', async () => {
  const bytes = writeAvro('long', [9007199254740993n]);
  const controller = new AbortController();
  const { signal } = controller;
  const source = {
    size: bytes.length,
    readRange(offset, length, received) {
      assert.equal(received, signal);
      return bytes.subarray(offset, offset + length);
    },
  };
  assert.deepEqual(await Array.fromAsync(streamAvro(source, { signal })), [9007199254740993n]);
  const reason = new Error('stopped by consumer');
  const stream = streamAvro(source, {
    signal,
    async decodeRecord() {
      controller.abort(reason);
      signal.throwIfAborted();
    },
  });
  await assert.rejects(stream.next(), error => error === reason);
  await assert.rejects(streamAvro({ size: 0 }, { signal }).next(), error => error === reason);
});

test('caller cancellation takes precedence over a transport rejection', async () => {
  const controller = new AbortController();
  const { signal } = controller;
  const reason = new Error('stop preview');
  const source = {
    size: 1024,
    async readRange() {
      controller.abort(reason);
      throw new Error('socket closed');
    },
  };
  await assert.rejects(streamAvro(source, { signal }).next(), error => error === reason);
});

test('reuses complete blocks and prefixes from the header read', async () => {
  for (const length of [4, 1024]) {
    const rows = ['x'.repeat(length)];
    const bytes = writeAvro('string', rows, { codec: 'null' });
    const ranges = [];
    const source = rangeSource(bytes, ranges, true);
    assert.deepEqual(await Array.fromAsync(streamAvro(source)), rows);
    assert.equal(ranges.length, length === 4 ? 1 : 2);
  }
});

test('streamAvro accepts exact byte views and ArrayBuffers with the same options', async () => {
  const bytes = writeAvro('long', [9007199254740993n]);
  const padded = new Uint8Array(bytes.length + 4);
  padded.set(bytes, 2);
  for (const input of [padded.subarray(2, -2), padded.buffer.slice(2, -2)]) {
    assert.deepEqual(await Array.fromAsync(streamAvro(input)), [9007199254740993n]);
    const signal = AbortSignal.abort();
    await assert.rejects(streamAvro(input, { signal }).next(), error => error === signal.reason);
  }
});
