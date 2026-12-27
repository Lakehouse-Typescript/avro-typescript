# Avro TypeScript — Apache Avro files and streams

Read, write, and stream Apache Avro files in TypeScript and JavaScript across Node.js, browsers, and Web Workers. Choose a reader for your schema and process records as they arrive.

[![npm version](https://img.shields.io/npm/v/avro-type)](https://www.npmjs.com/package/avro-type)
[![weekly downloads](https://img.shields.io/npm/dw/avro-type)](https://www.npmjs.com/package/avro-type)
[![license](https://img.shields.io/npm/l/avro-type)](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/LICENSE)
[![TypeScript types](https://img.shields.io/npm/types/avro-type)](https://www.npmjs.com/package/avro-type)

Node.js 22.15.0+ · [`avro-type` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#quick-start) · [Choose a reader](#choose-a-reader) · [Features](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/FEATURES.md) · [Guides](docs/) · [Development](#development) · [License](#license)

## Quick start

Install [avro-type from npm](https://www.npmjs.com/package/avro-type).

```sh
npm install avro-type
```

To build from source, see [Build and install locally](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/docs/development.md#build-and-install-locally).

Save this as `example.mts` and run `node --experimental-strip-types example.mts`.
The decoded record contains `item-1` and the quantity `42n`.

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

`writeAvro` returns a `Uint8Array` you can save as a `.avro` file. In Node.js, use `await writeFile('items.avro', bytes)` with `writeFile` from `node:fs/promises`. The `n` suffix creates a JavaScript `bigint`, which preserves the full range of an Avro `long`.

`file.records` is a lazy, repeatable iterable. For a total, keep a running
`bigint` as you visit each record. To keep every decoded object for repeated
lookups, call `Array.from(file.records)` once and reuse the resulting array.

For a stream of uploads, set a budget for each decoded block. For example,
`readAvro(bytes, { readLimits: { avroDecodedBlockBytes: 8 * 1024 * 1024 } })`
allows 8 MiB per block after decompression. The [read limits](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/docs/api.md#read-limits)
also cover record counts and nested collections.

## Choose a reader

- Use `readAvro` when you already have the file bytes.
- Use `streamAvro` to read a large file one block at a time. The [streaming examples](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/docs/api.md#stream-a-file) show a browser file and a local Node.js file.
- Use `writeAvroStream` to write a large file as blocks from an iterable or async iterable.
- Use `compileAvroDatum` to encode and decode individual binary values for messaging formats. See the [datum guide](docs/api.md#encode-individual-datums).

See the [API guide](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/docs/api.md) for metadata, compression, and read limits.

### Stream from a range source

Append this to the quick start to stream the same file. The `RangeSource`
shape also works with Arrow IPC and Parquet. Each call returns exactly
`length` bytes from the zero-based `offset`.

```ts
import { streamAvro, type RangeSource } from 'avro-type';

const source: RangeSource = {
  size: bytes.length,
  readRange(offset, length) {
    return bytes.subarray(offset, offset + length);
  },
};
for await (const item of streamAvro(source)) console.log(item);
```

With remote storage, return a promise for the bytes and forward the optional
third argument, `signal`, to the storage client. The reader fetches the next
block prefix with the current block to save a round trip. You can also pass a
`Uint8Array`, an `ArrayBuffer` or a source with `read(start, end)` using an
exclusive end offset.

## Verify a completed upload

The [Node.js ingestion example](docs/verified-ingestion.mjs) checks a completed
object against a trusted producer manifest before returning its records.
This also detects repeated blocks that pass individual Avro decoding checks.
Copy that helper to `verified-ingestion.mjs` beside your script. This snippet
uses the uploaded `bytes`, the storage provider’s `object`, and the producer’s
`manifest` from your application.

```js
import { verifyAvroUpload } from './verified-ingestion.mjs';

const records = verifyAvroUpload(bytes, object.generation, {
  generation: manifest.generation,
  expectedBytes: BigInt(manifest.bytes),
  expectedRows: BigInt(manifest.rows),
  sha256: manifest.sha256,
});
```

Store the lowercase SHA-256 digest and counts with the producer's immutable
object generation. Keep the verified bytes unchanged while iterating. The
example validates the complete object before returning its repeatable record
iterable, and keeps the uploaded bytes in memory.

For large streams, stage rows under a key containing the object path,
generation and row number. Publish the staged rows together after validating
the complete object and row count. On an interrupted read, resume from a
verified checkpoint or replay the same generation using the same keys.

## Validate records as you read

Use a synchronous `decodeRecord` with `readAvro`. The returned type becomes the record type. `streamAvro` also accepts an asynchronous decoder. `AvroRecordError` carries a zero-based `index` and the original `cause`.

```ts
import { readAvro, writeAvro } from 'avro-type';

const bytes = writeAvro({ type: 'record', name: 'Event', fields: [{ name: 'id', type: 'string' }] }, [{ id: 'a' }]);
const file = readAvro(bytes, {
  decodeRecord(row) {
    if (typeof row === 'object' && row && 'id' in row && typeof row.id === 'string') return row.id;
    throw new TypeError('Expected a string id');
  },
});
for (const id of file.records) console.log(id.toUpperCase());
```

## Lakehouse TypeScript ecosystem

Open-source data infrastructure libraries for TypeScript and JavaScript.

- [iceberg-typescript](https://www.npmjs.com/package/iceberg-typescript) — Apache Iceberg tables.
- [delta-typescript](https://www.npmjs.com/package/delta-typescript) — Delta Lake tables.
- [iceberg-sql](https://www.npmjs.com/package/iceberg-sql) — Embedded SQL.
- [iceberg-catalog](https://www.npmjs.com/package/iceberg-catalog) — REST catalog and SQL server.
- [parquet-typescript](https://www.npmjs.com/package/parquet-typescript) — Parquet files.
- [avro-type](https://www.npmjs.com/package/avro-type) — Avro files and serialization.

## Narrow caught errors

Import `isAvroReadLimitError` from `avro-type` or `avro-type/errors`.
`isAvroReadLimitError(error, 'block bytes')` narrows `error.resource` to
`'block bytes'`. Pass several values to match any of them, or just `error` to
match the class.

## Development

Build and check the package from a local checkout.

```sh
npm install
npm run build
npm test
```

### Count storage requests

The first header read can also contain the block prefix or the entire block.
A small container fits in one request. The range tests count requests for
both a small string and a larger uncompressed payload.

```sh
npm run build
node --test test/avro.test.mjs
```

## License

[Apache License 2.0](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/LICENSE) · [Third-party notices](https://github.com/Lakehouse-Typescript/avro-typescript/blob/main/THIRD_PARTY_NOTICES)

[lh-pkg]: https://www.npmjs.com/package/avro-type
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
