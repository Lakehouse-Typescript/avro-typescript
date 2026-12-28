# Avro TypeScript — Read and write Apache Avro files

Use `avro-type` to encode records, read Avro container files and stream data one block at a time. The library runs in Node.js, browsers and Web Workers.

[![npm version](https://img.shields.io/npm/v/avro-type)](https://www.npmjs.com/package/avro-type)
[![weekly downloads](https://img.shields.io/npm/dw/avro-type)](https://www.npmjs.com/package/avro-type)
[![license](https://img.shields.io/npm/l/avro-type)](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/avro-type)](https://www.npmjs.com/package/avro-type)

[Features](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/FEATURES.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs)

## Quick start

Use Node.js 22.15+ for this example.

```sh
npm install avro-type
```

Save this as `example.mts` and run `node --experimental-strip-types example.mts`. The record survives a round trip through an Avro container in memory.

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
  console.log(item); // { name: 'item-1', quantity: 42n }
}
```

The printed quantity is `42n`. A JavaScript `bigint` preserves the full range of an Avro `long`. To save the file, write the `Uint8Array` returned by `writeAvro` to disk.

## Choose a reader

- `readAvro` iterates over records when you already have the bytes.
- `streamAvro` processes blocks from a [range source](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/GUIDE.md#stream-from-a-range-source).
- `compileAvroDatum` encodes and decodes [individual values](docs/api.md#encode-individual-datums) for messages.

[Streaming and validation](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/GUIDE.md) · [API](docs/api.md) · [Development](docs/development.md)

[Apache 2.0](LICENSE)
