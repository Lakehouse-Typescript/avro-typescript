# Avro TypeScript

Use `avro-type` to read and write Apache Avro files in Node.js, browsers and Web Workers. You can stream a file one block at a time or encode a single message for a queue.

Node.js 22.15+ · [`avro-type` on npm](https://www.npmjs.com/package/avro-type) · [Quick start](#quick-start) · [Install from source](#install-from-source) ·
[Keep large IDs exact](#keep-large-ids-exact) · [Features](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

[![npm version](https://img.shields.io/npm/v/avro-type)](https://www.npmjs.com/package/avro-type)
[![weekly downloads](https://img.shields.io/npm/dw/avro-type)](https://www.npmjs.com/package/avro-type)
[![license](https://img.shields.io/npm/l/avro-type)](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/avro-type)](https://www.npmjs.com/package/avro-type)

## Quick start

Write one item to an in-memory Avro file and read it back.

```sh
npm install avro-type
```

Save this as `example.mts` and run `node --experimental-strip-types example.mts`.

```ts
import { readAvro, writeAvro, type AvroSchema } from 'avro-type';

const schema: AvroSchema = {
  type: 'record',
  name: 'Item',
  fields: [
    { name: 'name', type: 'string' },
    { name: 'quantity', type: 'long' },
  ],
};

const bytes = writeAvro(schema, [
  { name: 'item-1', quantity: 42n },
]);

const file = readAvro(bytes);
for (const item of file.records) {
  console.log(item); // Item { name: 'item-1', quantity: 42n }
}
```

Why does `item-1` have a quantity of `42n`? The `n` marks a JavaScript `bigint`, which preserves the full range of an Avro `long`.

To save the file, write the `Uint8Array` returned by `writeAvro` to disk.

## Choose a reader

- `readAvro` iterates over records when you already have the bytes.
- `streamAvro` reads [Node streams and fetch responses](docs/api.md#read-byte-chunks) or a [range source](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/GUIDE.md#stream-from-a-range-source).
- `compileAvroDatum` encodes and decodes [individual values](docs/api.md#encode-individual-datums) for messages.

## Keep large IDs exact

Try the [integer round trip](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#keep-64-bit-identifiers) to follow an ID through Avro, Arrow and Protobuf. Compare the decimal digits after each decode with the original `bigint`.

[Streaming and validation](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/GUIDE.md) · [API](docs/api.md) · [Development](docs/development.md)

## Run the example locally

From the repository root, run `npm run demo` after installing dependencies to try the [local example](examples/quickstart.mts). The decoded item has quantity `42n`.

## Install from source

Run these commands from the repository root to test the package in a temporary project. The final command prints `readAvro`, confirming that the installed package exports it.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
(cd "$app" && node --input-type=module -e "import { readAvro } from 'avro-type'; console.log(readAvro.name)")
```
