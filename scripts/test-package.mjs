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
  import { compileAvroDatum, readAvro, streamAvro, writeAvro } from 'avro-type';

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
    import { compileAvroDatum, readAvro, streamAvro, writeAvro, type AvroDatumOptions, type AvroSchema } from 'avro-type';
    const schema: AvroSchema = { type: 'long' };
    const bytes: Uint8Array = writeAvro(schema, [1n]);
    const datum = compileAvroDatum(schema);
    const datumBytes: Uint8Array = datum.encode(1n);
    const value: unknown = datum.decode(datumBytes);
    const options: AvroDatumOptions = { readerSchema: schema };
    compileAvroDatum('int', options).decode(Uint8Array.of(2));
    [schema].map(compileAvroDatum);
    const records: Iterable<unknown> = readAvro(bytes).records;
    const stream: AsyncIterable<unknown> = streamAvro({
      size: bytes.length,
      async read(from, to) { return bytes.subarray(from, to); },
    });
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
