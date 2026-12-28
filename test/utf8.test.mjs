import assert from 'node:assert/strict';
import test from 'node:test';
import * as node from '../dist/index.js';
import * as browser from '../dist/browser.js';

const invalid = { icebergCode: 'INVALID_ARGUMENT', message: /unpaired surrogate/i };
const corrupt = { icebergCode: 'CORRUPT_DATA', message: /UTF-8/ };
const labels = { type: 'map', values: 'int' };
const text = '\ufeffcafé\0世界🌍\ufffd';

for (const [platform, api] of [['Node', node], ['browser', browser]]) {
  const { compileAvroDatum, readAvro, streamAvro, writeAvro, writeAvroStream } = api;
  async function rejectsFile(data, options) {
    assert.throws(() => [...readAvro(data, options).records], corrupt);
    await assert.rejects(Array.fromAsync(streamAvro(data, options)), corrupt);
  }

  test(platform + ' rejects unpaired surrogates before encoding strings and map keys', async () => {
    const datum = compileAvroDatum('string');
    for (const value of ['\ud800', '\udfff', 'a\udc00\ud800b', text + '\ud800']) {
      assert.throws(() => datum.encode(value), invalid);
    }
    const map = new Map([['\ud800', 1], ['\ud801', 2]]);
    assert.throws(() => compileAvroDatum(labels).encode(map), invalid);
    assert.throws(() => writeAvro(labels, [Object.fromEntries(map)]), invalid);
    await assert.rejects(Array.fromAsync(writeAvroStream(labels, [map])), invalid);
    assert.throws(() => compileAvroDatum({
      type: 'record', name: 'Item', fields: [{ name: 'name', type: 'string', default: '\ud800' }],
    }), invalid);
    for (const metadata of [{ source: '\ud800' }, { ['\ud800']: 'source' }]) {
      assert.throws(() => writeAvro('null', [], { metadata }), invalid);
      await assert.rejects(writeAvroStream('null', [], { metadata }).next(), invalid);
    }
  });

  test(platform + ' preserves the BOM, Unicode replacement character and exact binary views', async () => {
    const datum = compileAvroDatum('string');
    const value = datum.encode(text);
    const padded = Uint8Array.of(255, ...value, 255);
    assert.equal(datum.decode(padded.subarray(1, -1)), text);
    const entries = { [text]: 1, [text.slice(1)]: 2, '\ufffd': 3, '': 4 };
    const file = writeAvro(labels, [entries], { metadata: { [text]: text } });
    assert.deepEqual([...readAvro(file).records], [entries]);
    assert.deepEqual(await Array.fromAsync(streamAvro(file)), [entries]);
    assert.deepEqual([...readAvro(file).metadata[text]], [...Buffer.from(text)]);
    const strings = writeAvro('string', [text]);
    const [bytes] = readAvro(strings, { readerSchema: 'bytes' }).records;
    assert.deepEqual([...bytes], [...Buffer.from(text)]);
    assert.deepEqual(await Array.fromAsync(streamAvro(writeAvro('bytes', [bytes]), {
      readerSchema: 'string',
    })), [text]);
  });

  test(platform + ' validates UTF-8 only for text, including bytes promoted to string', async () => {
    const datum = compileAvroDatum('string');
    for (const bytes of [
      [0xff], [0x80], [0xc0, 0x80], [0xe2, 0x82], [0xed, 0xa0, 0x80],
      [0xf4, 0x90, 0x80, 0x80], [0xef, 0xbf, 0xbd, 0xff],
    ]) {
      assert.throws(() => datum.decode(Uint8Array.of(bytes.length * 2, ...bytes)), corrupt);
    }
    const raw = Uint8Array.of(0xff, 0x80, 0x00);
    const file = writeAvro('bytes', [raw]);
    const [decoded] = readAvro(file).records;
    assert.deepEqual([...decoded], [...raw]);
    await rejectsFile(file, { readerSchema: 'string' });
    const fixed = compileAvroDatum({ type: 'fixed', name: 'Key', size: raw.length });
    assert.deepEqual([...fixed.decode(fixed.encode(raw))], [...raw]);
  });

  test(platform + ' catches malformed strings and map keys even during projection', async () => {
    const readerSchema = { type: 'record', name: 'Item', fields: [{ name: 'id', type: 'int' }] };
    for (const [type, value] of [['string', 'field-text'], [labels, { 'field-text': 1 }]]) {
      const schema = { ...readerSchema, fields: [{ name: 'old', type }, ...readerSchema.fields] };
      const file = Buffer.from(writeAvro(schema, [{ old: value, id: 7 }], { codec: 'null' }));
      const start = file.indexOf('field-text');
      assert.ok(start >= 0);
      file[start] = 0xff;
      await rejectsFile(file);
      await rejectsFile(file, { readerSchema });
      if (type === 'string') {
        await rejectsFile(file, { readerSchema: {
          ...readerSchema, fields: [{ name: 'old', type: 'bytes' }],
        } });
      }
    }
  });

  test(platform + ' validates header text and preserves opaque metadata bytes', async () => {
    const file = writeAvro({ type: 'string', doc: 'schema-text' }, ['ok'], {
      codec: 'null', metadata: { 'source-name': 'opaque-data' },
    });
    for (const token of ['avro.codec', 'source-name', 'schema-text', 'null', 'opaque-data']) {
      const bytes = Buffer.from(file);
      const offset = bytes.indexOf(token);
      assert.ok(offset >= 0);
      bytes[offset] = 0xff;
      if (token === 'opaque-data') {
        assert.equal(readAvro(bytes).metadata['source-name'][0], 0xff);
        assert.deepEqual(await Array.fromAsync(streamAvro(bytes)), ['ok']);
      } else {
        assert.throws(() => readAvro(bytes), corrupt);
        await assert.rejects(streamAvro(bytes).next(), corrupt);
      }
    }
  });
}
