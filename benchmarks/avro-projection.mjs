// Run after building a clean checkout and one with the patch.
// node avro-projection.mjs path/to/before/dist/index.js path/to/after/dist/index.js
import { strict as assert } from 'node:assert';
import { resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { performance } from 'node:perf_hooks';

const paths = process.argv.slice(2);
assert.equal(paths.length, 2, 'Provide baseline and patched dist/index.js paths');
const [base, patched] = await Promise.all(paths.map(p => import(pathToFileURL(resolve(p)))));
const rows = 2048;
const width = 1536;
const readerSchema = {
  type: 'record', name: 'Point', fields: [{name: 'id', type: 'int'}],
};
const writerSchema = {
  ...readerSchema,
  fields: [{name: 'vector', type: { type: 'array', items: 'float' }}, ...readerSchema.fields],
};
const vector = Float32Array.from({ length: width }, (_, i) => Math.sin(i));
const events = Array.from({ length: rows }, (_, id) => ({ id, vector }));
const median = a => a.slice().sort((a, b) => a - b)[Math.floor(a.length / 2)];
for (const codec of ['null', 'deflate']) {
  const data = base.writeAvro(writerSchema, events, { codec });
  function scan(lib) {
    let check = 0;
    let count = 0;
    const start = performance.now();
    for (const row of lib.readAvro(data, { readerSchema }).records) {
      check += row.id;
      count++;
    }
    const time = performance.now() - start;
    assert.equal(count, rows);
    assert.equal(check, rows * (rows - 1) / 2);
    return time;
  }
  const before = [], after = [];
  for (let i = 0; i < 7 + 21; i++) {
    const [t0, t1] = i % 2 ? [scan(base), scan(patched)] : [scan(patched), scan(base)].reverse();
    if (i >= 7) {
      before.push(t0);
      after.push(t1);
    }
  }
  console.log(JSON.stringify({
    node: process.version, codec, width, rows, bytes: data.length,
    pairs: before.length, checksum: rows * (rows - 1) / 2,
    beforeMs: median(before), afterMs: median(after), speedup: median(before) / median(after),
    before, after,
  }));
}

