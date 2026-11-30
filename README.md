# Avro TypeScript

Read, stream, and write Avro files in Node.js, browsers, and Web Workers. An Avro file stores its schema alongside its records, so the reader can use the schema in the file.

## Quick start

When the first release candidate is available on npm, install it with `npm install avro-typescript@0.1.0-rc.1` or `yarn add avro-typescript@0.1.0-rc.1`. To try it from this checkout today, see [Build and install locally](docs/development.md#build-and-install-locally).

```ts
import { readAvro, writeAvro, type AvroSchema } from 'avro-typescript';

const schema: AvroSchema = {
  type: 'record',
  name: 'City',
  fields: [
    { name: 'name', type: 'string' },
    { name: 'population', type: 'long' },
  ],
};

const bytes = writeAvro(schema, [
  { name: 'Berlin', population: 3_900_000n },
]);

const file = readAvro(bytes);
for (const city of file.records) {
  console.log(city); // { name: 'Berlin', population: 3900000n }
}
```

`writeAvro` returns a `Uint8Array` you can save as a `.avro` file. In Node.js, use `await writeFile('cities.avro', bytes)` with `writeFile` from `node:fs/promises`. The `n` suffix creates a JavaScript `bigint`, which preserves the full range of an Avro `long`.

## Choose a reader

- Use `readAvro` when you already have the file bytes.
- Use `streamAvro` to read a large file one block at a time. The [streaming examples](docs/api.md#stream-a-file) show a browser file and a local Node.js file.

See the [API guide](docs/api.md) for metadata, compression, and read limits.
