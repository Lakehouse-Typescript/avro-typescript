import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright-core';

const archive = process.argv[2];
assert.ok(archive, 'Pass the path to the packed tarball');
const root = await mkdtemp(join(tmpdir(), 'avro-package-'));

const smoke = `
  import { compileAvroDatum, isAvroReadLimitError, readAvro, streamAvro, writeAvro } from 'avro-type';

  export async function verify() {
    const schema = {
      type: 'record', name: 'Event',
      fields: [{ name: 'id', type: 'long' }, { name: 'name', type: 'string' }],
    };
    for (const codec of ['null', 'deflate', 'snappy', 'zstandard']) {
      const bytes = writeAvro(schema, [{ id: -9007199254740997n, name: '世界' }], { codec });
      const { records } = readAvro(bytes);
      const [record] = records;
      if (record.id !== -9007199254740997n || record.name !== '世界') throw new Error(codec);
      try {
        Array.from(readAvro(bytes, { readLimits: { avroDecodedBlockBytes: 1 } }).records);
        throw new Error('decoded limit ' + codec);
      } catch (error) {
        if (!isAvroReadLimitError(error, 'Avro decoded block size') || error.unit !== 'bytes' ||
            error.limitName !== 'avroDecodedBlockBytes' || error.limit !== 1 || error.actual <= error.limit) throw error;
      }
      const body = new Response(bytes).body;
      const streamed = await Array.fromAsync(streamAvro(body));
      if (streamed.length !== 1 || streamed[0].id !== record.id || body.locked) {
        throw new Error('response body ' + codec);
      }
      for await (const value of streamAvro({
        size: bytes.length,
        async read(from, to) { return bytes.subarray(from, to); }
      })) {
        if (value.id !== record.id) throw new Error('stream ' + codec);
      }
    }
    const binary = new Uint8Array([99, 0, 255, 99]).subarray(1, 3);
    const datum = compileAvroDatum('bytes');
    const decoded = datum.decode(datum.encode(binary));
    if (decoded.length !== 2 || decoded[0] !== 0 || decoded[1] !== 255) {
      throw new Error('individual datum');
    }
    const evolved = compileAvroDatum(schema, {
      readerSchema: { ...schema, fields: [{ name: 'label', aliases: ['name'], type: 'string' }] },
    });
    const event = evolved.decode(evolved.encode({ id: 42n, name: '世界' }));
    if (event.label !== '世界' || 'id' in event) throw new Error('datum schema resolution');
    const fixed = { type: 'fixed', name: 'Pair', size: 2 };
    for (const schema of ['bytes', fixed, ['null', 'bytes'], ['null', fixed]]) {
      const [value] = readAvro(writeAvro(schema, [binary])).records;
      if (value.length !== 2 || value[0] !== 0 || value[1] !== 255) {
        throw new Error('binary round trip');
      }
    }
    return 'ok';
  }
`;

let server;
let browser;
try {
  await writeFile(join(root, 'package.json'), '{"private":true,"type":"module"}');
  const npm = process.platform === 'win32' ? 'npm.cmd' : 'npm';
  execFileSync(npm, [
    'install', '--offline', '--ignore-scripts', '--no-audit', '--no-fund',
    resolve(archive),
  ], { cwd: root, stdio: 'inherit' });

  await writeFile(join(root, 'consumer.mjs'), smoke + '\nawait verify();\n');
  execFileSync(process.execPath, ['consumer.mjs'], { cwd: root, stdio: 'inherit' });

  const typecheck = `
    import {
      compileAvroDatum, isAvroReadLimitError, readAvro, streamAvro, validateAvroReadLimits, writeAvro,
      type AvroDatumOptions, type AvroReadOptions, type AvroSchema, type AvroReadLimitOptions,
      type AvroDecodedReadOptions, type AvroDecodedStreamOptions, type AvroReadLimitName, type AvroValueOf,
    } from 'avro-type';
    import type { AvroField, AvroNonUnionSchema, AvroPrimitive, AvroResolutionOptions } from 'avro-type';
    const primitive: AvroPrimitive = 'long';
    const field: AvroField = { name: 'id', type: primitive, order: 'ascending', doc: 'Row ID' };
    const record: AvroNonUnionSchema = { type: 'record', name: 'Row', fields: [field] };
    const resolution: AvroResolutionOptions = { readerSchema: record };
    compileAvroDatum(record, resolution);
    const schema: AvroSchema = { type: 'long' };
    const bytes: Uint8Array = writeAvro(schema, [1n]);
    const datum = compileAvroDatum(schema);
    const datumBytes: Uint8Array = datum.encode(1n);
    const literal = {
      type: 'record', name: 'Entry', fields: [
        { name: 'id', type: 'long' },
        { name: 'tags', type: { type: 'array', items: ['null', 'string'] } },
        { name: 'value', type: { type: 'map', values: 'double' } },
      ],
    } as const satisfies AvroSchema;
    writeAvro(literal, []);
    const entry: AvroValueOf<typeof literal> = compileAvroDatum(literal).decode(bytes);
    const id: bigint = entry.id;
    const tag: string | null = entry.tags[0];
    const valueOrMissing: number | undefined = entry.value.temperature;
    // @ts-expect-error The schema supplies exactly these literal field names.
    void entry.name;
    const resolved = compileAvroDatum(literal, { readerSchema: {
      type: 'record', name: 'Entry', fields: [{ name: 'code', aliases: ['id'], type: 'long' }],
    } }).decode(bytes);
    const code: bigint = resolved.code;
    // @ts-expect-error The reader schema controls the decoded names.
    void resolved.id;
    const promoted: bigint = compileAvroDatum('int', { readerSchema: 'long' }).decode(bytes);
    const physical: Uint8Array = compileAvroDatum({ type: 'bytes', logicalType: 'decimal' }).decode(bytes);
    const maybe: string | null = compileAvroDatum(['string', 'null'] as const).decode(bytes);
    // @ts-expect-error Multiple physical branches may be tagged at runtime.
    const tagged: number = compileAvroDatum(['int', 'double']).decode(bytes);
    function unknownReader(options: AvroDatumOptions) {
      // @ts-expect-error An optional reader schema can change the decoded value.
      const fixed: number = compileAvroDatum('int', options).decode(bytes);
      return fixed;
    }
    function namedField(name: 'id' | 'other') {
      const row = compileAvroDatum({ type: 'record', name: 'Named', fields: [{ name, type: 'long' }] }).decode(bytes);
      const candidate: bigint | undefined = row.id;
      // @ts-expect-error The name is chosen at runtime.
      const certain: bigint = row.id;
      return candidate;
    }
    function spreadFields(fields: readonly { name: 'note'; type: 'string' }[]) {
      const row = compileAvroDatum({
        type: 'record', name: 'Profile',
        fields: [{ name: 'id', type: 'long' }, ...fields, { name: 'active', type: 'boolean' }],
      }).decode(bytes);
      const fixed: { id: bigint; active: boolean } = row;
      const note: string | undefined = row.note;
      // @ts-expect-error The list may be empty even when its element has a literal name.
      const certain: string = row.note;
      const dynamic = compileAvroDatum({ type: 'record', name: 'Dynamic', fields }).decode(bytes);
      // @ts-expect-error No field is guaranteed for an arbitrary dynamic list.
      const missing: string = dynamic.note;
      return { fixed, note };
    }
    const value: unknown = datum.decode(datumBytes);
    const options: AvroDatumOptions = { readerSchema: schema };
    compileAvroDatum('int', options).decode(Uint8Array.of(2));
    [schema].map(compileAvroDatum);
    const limits: AvroReadOptions = { maxHeaderBytes: 1024, readLimits: { avroDecodedBlockBytes: 4096 } };
    const records: Iterable<unknown> = readAvro(bytes, limits).records;
    const buffered: AvroDecodedReadOptions<number> = { ...limits, decodeRecord: (_, index) => index };
    const streamed: AvroDecodedStreamOptions<number> = { ...limits, decodeRecord: async (_, index) => index };
    const indexes: Iterable<number> = readAvro(bytes, buffered).records;
    const asyncIndexes: AsyncIterable<number> = streamAvro(bytes, streamed);
    const mixed = streamAvro(bytes, { decodeRecord: (_, i) => i ? 10 : Promise.resolve('first') });
    const combined: AsyncIterable<number | string> = mixed;
    // @ts-expect-error The asynchronous branch can yield a string.
    const justNumbers: AsyncIterable<number> = mixed;
    const explicit: AsyncIterable<number> = streamAvro<number>(bytes, { decodeRecord: async (_, i) => i });
    const inferred: Iterable<string> = readAvro(bytes, { decodeRecord: (row) => String(row) }).records;
    // @ts-expect-error Buffered decoders are synchronous, including reusable options.
    readAvro(bytes, streamed);
    // @ts-expect-error An inline async decoder belongs on streamAvro.
    readAvro(bytes, { decodeRecord: async () => 1 });
    // @ts-expect-error A decoder returning a promise on just one branch is asynchronous.
    readAvro(bytes, { decodeRecord: (row) => row ? 1 : Promise.resolve(2) });
    function checkOptions(value: unknown) {
      validateAvroReadLimits(value);
      const options: AvroReadLimitOptions | undefined = value;
      return options;
    }
    function failure(error: unknown) {
      if (isAvroReadLimitError(error, 'Avro decoded block size')) {
        const name: 'avroDecodedBlockBytes' = error.limitName;
        return name;
      }
      if (isAvroReadLimitError(error)) {
        const name: AvroReadLimitName | undefined = error.limitName;
        return name;
      }
    }
    const stream: AsyncIterable<unknown> = streamAvro({
      size: bytes.length,
      async read(from, to) { return bytes.subarray(from, to); },
    }, limits);
    const body = new Response().body;
    if (body) {
      const ids: AsyncIterable<number> = streamAvro(body, { decodeRecord: async (_, index) => index });
      console.log(ids);
    }
    console.log(records, stream);
  `;
  await mkdir(join(root, 'types'));
  await writeFile(join(root, 'types', 'index.ts'), typecheck);
  await writeFile(join(root, 'tsconfig.json'), JSON.stringify({
    compilerOptions: {
      strict: true, noEmit: true, types: [], target: 'ES2024',
      module: 'ESNext', moduleResolution: 'Bundler', customConditions: ['browser'],
    },
    include: ['types'],
  }));
  const tsc = fileURLToPath(new URL('../node_modules/typescript/bin/tsc', import.meta.url));
  execFileSync(process.execPath, [tsc, '-p', '.'], { cwd: root, stdio: 'inherit' });

  const installed = join(root, 'node_modules', 'avro-type');
  const info = JSON.parse(await readFile(join(installed, 'package.json'), 'utf8'));
  const exports = info.exports['.'];
  assert.equal(exports.workerd, exports.browser);
  assert.equal(exports.worker, exports.browser);
  const bundle = await readFile(join(installed, exports.browser));
  const browserSmoke = smoke.replace("'avro-type'", "'/avro.js'");
  const routes = new Map([
    ['/', ['text/html', '<!DOCTYPE html><title>Avro package smoke test</title>']],
    ['/avro.js', ['text/javascript', bundle]],
    ['/smoke.js', ['text/javascript', browserSmoke]],
    ['/worker.js', ['text/javascript', `
      import { verify } from '/smoke.js';
      postMessage(await verify());
    `]],
  ]);
  server = createServer((request, response) => {
    const route = routes.get(request.url);
    if (route) {
      response.writeHead(200, { 'Content-Type': route[0] }).end(route[1]);
    } else {
      response.writeHead(404).end();
    }
  });
  await new Promise((listening) => server.listen(0, '127.0.0.1', listening));
  browser = await chromium.launch();
  const page = await browser.newPage();
  await page.goto(`http://127.0.0.1:${server.address().port}`);
  assert.equal(await page.evaluate(async () => (await import('/smoke.js')).verify()), 'ok');
  assert.equal(await page.evaluate(() => new Promise((done, reject) => {
    const worker = new Worker('/worker.js', { type: 'module' });
    worker.onmessage = ({ data }) => { worker.terminate(); done(data); };
    worker.onerror = (error) => { worker.terminate(); reject(new Error(error.message)); };
  })), 'ok');
  console.log('Verified installed Node.js, TypeScript, Chromium, and worker exports.');
} finally {
  await browser?.close();
  if (server) await new Promise((closed) => server.close(closed));
  await rm(root, { recursive: true, force: true });
}
