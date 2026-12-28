import { createRequire } from 'node:module';
import { readFile, writeFile } from 'node:fs/promises';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';

const root = fileURLToPath(new URL('..', import.meta.url));
const require = createRequire(import.meta.url);
const src = resolve(root, 'src');
const web = (name) => resolve(src, 'web', name + '.ts');
const aliases = new Map([
  ['buffer', require.resolve('buffer/')],
  ['node:buffer', web('buffer')],
  ['node:crypto', web('crypto')],
  ['node:zlib', web('zlib')],
  [resolve(src, 'compression/avro-optional-codecs.js'), web('avro-optional-codecs')],
  [resolve(src, 'runtime/random.js'), web('random')],
  [resolve(src, 'runtime/codegen.js'), web('runtime-codegen')],
]);

const { metafile } = await build({
  absWorkingDir: root,
  entryPoints: ['src/index.ts'],
  outfile: 'dist/browser.js',
  bundle: true,
  format: 'esm',
  platform: 'browser',
  target: 'es2024',
  inject: [web('globals')],
  minify: true,
  metafile: true,
  legalComments: 'none',
  banner: { js: '/*! See browser.js.LICENSE.txt for license notices. */' },
  plugins: [{
    name: 'browser-platform',
    setup(builder) {
      builder.onResolve({ filter: /^(?:\.|node:|buffer$)/ }, (args) => {
        const key = args.path.startsWith('.')
          ? resolve(dirname(args.importer), args.path)
          : args.path;
        const path = aliases.get(key);
        if (path) return { path };
      });
    },
  }],
});

const dependencies = new Set(
  Object.keys(metafile.inputs).flatMap((path) => {
    const match = /^node_modules\/((?:@[^/]+\/)?[^/]+)\//.exec(path);
    return match ? [match[1]] : [];
  }),
);
const notices = await Promise.all([...dependencies].sort().map(async (name) => {
  const license = await readFile(resolve(root, 'node_modules', name, 'LICENSE'), 'utf8');
  return name + '\n\n' + license.trim();
}));
await writeFile(resolve(root, 'dist/browser.js.LICENSE.txt'), notices.join('\n\n') + '\n');
