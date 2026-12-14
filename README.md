# Avro TypeScript

[![npm version](https://img.shields.io/npm/v/avro-type)](https://www.npmjs.com/package/avro-type)
[![weekly downloads](https://img.shields.io/npm/dw/avro-type)](https://www.npmjs.com/package/avro-type)
[![license](https://img.shields.io/npm/l/avro-type)](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/avro-type)](https://www.npmjs.com/package/avro-type)

Read, write, and stream Apache Avro files in TypeScript and JavaScript, in Node.js, browsers, and Web Workers.

## Quick start

Install [avro-type from npm](https://www.npmjs.com/package/avro-type).

```sh
npm install avro-type
# or
yarn add avro-type
```

To build from source, see [Build and install locally](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/docs/development.md#build-and-install-locally).

```ts
import { readAvro, writeAvro, type AvroSchema } from 'avro-type';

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
- Use `streamAvro` to read a large file one block at a time. The [streaming examples](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/docs/api.md#stream-a-file) show a browser file and a local Node.js file.

See the [API guide](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/docs/api.md) for metadata, compression, and read limits.

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript) — Apache Iceberg tables.
- [delta-typescript](https://www.npmjs.com/package/delta-typescript) — Delta Lake tables.
- [iceberg-sql](https://www.npmjs.com/package/iceberg-sql) — Embedded SQL.
- [iceberg-catalog](https://www.npmjs.com/package/iceberg-catalog) — REST catalog and SQL server.
- [parquet-typescript](https://www.npmjs.com/package/parquet-typescript) — Parquet files.
- [avro-type](https://www.npmjs.com/package/avro-type) — Avro files and serialization.

## License

[Apache License 2.0](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/LICENSE) · [Third-party notices](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/THIRD_PARTY_NOTICES)
