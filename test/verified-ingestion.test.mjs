import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import test from 'node:test';
import { readAvro, writeAvroStream } from '../dist/index.js';
import { verifyAvroUpload } from '../docs/verified-ingestion.mjs';

test('a trusted manifest catches valid repeated blocks, substitutions and partial uploads', async () => {
  const chunks = await Array.fromAsync(writeAvroStream('string', ['original'], { codec: 'null' }));
  const bytes = Buffer.concat(chunks);
  const manifest = {
    generation: 'v1', expectedRows: 1n, expectedBytes: BigInt(bytes.length),
    sha256: createHash('sha256').update(bytes).digest('hex'),
  };
  const verify = (input) => verifyAvroUpload(input, 'v1', manifest);
  assert.deepEqual([...verify(bytes)], ['original']);
  const duplicate = Buffer.concat([...chunks, ...chunks.slice(3)]);
  assert.deepEqual([...readAvro(duplicate).records], ['original', 'original']);
  assert.throws(() => verify(duplicate), /byte count/);
  assert.throws(() => verify(bytes.subarray(0, -1)), /byte count/);
  const changed = Buffer.from(bytes);
  const offset = changed.indexOf('original');
  assert.ok(offset >= 0);
  changed[offset] ^= 1;
  assert.throws(() => verify(changed), /digest/);
  assert.throws(() => verifyAvroUpload(bytes, 'v2', manifest), /generation/);
  assert.throws(() => verifyAvroUpload(bytes, 'v1', { ...manifest, expectedRows: 2n }), /row count/);
});
