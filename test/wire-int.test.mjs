import assert from 'node:assert/strict';
import test from 'node:test';
import { TruncatedAvroRecord, WireCursor } from '../dist/avro/wire-cursor.js';

test('wide Avro ints consume exactly four or five bytes', () => {
  const cursor = new WireCursor(Buffer.from([
    0x80, 0x80, 0x80, 0x01,
    0xff, 0xff, 0xff, 0x7f,
    0xfe, 0xff, 0xff, 0xff, 0x0f,
    0xff, 0xff, 0xff, 0xff, 0x0f,
  ]));
  assert.equal(cursor.int(), 2 ** 20);
  assert.equal(cursor.int(), -(2 ** 27));
  assert.equal(cursor.int(), 2 ** 31 - 1);
  assert.equal(cursor.int(), -(2 ** 31));
  cursor.finish();
});

test('wide ints reject truncation and overflow', () => {
  for (const size of [3, 4]) {
    assert.throws(() => new WireCursor(Buffer.alloc(size, 128)).int(), TruncatedAvroRecord);
  }
  for (const fifth of [16, 128]) {
    const cursor = new WireCursor(Buffer.of(128, 128, 128, 128, fifth));
    assert.throws(() => cursor.int(), /Invalid Avro int/);
  }
});

test('negative text length is invalid even with trailing bytes', () => {
  assert.throws(() => new WireCursor(Buffer.of(1, 65)).text(), {
    icebergCode: 'CORRUPT_DATA',
    message: 'Negative Avro byte length',
  });
  assert.throws(() => new WireCursor(Buffer.of(2)).text(), TruncatedAvroRecord);
});
