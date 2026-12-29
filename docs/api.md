# API guide

## Write a stream

`writeAvroStream(schema, records, options?)` yields chunks of one Avro container.
It accepts synchronous and asynchronous iterables and supports the same `codec`,
`level`, and `metadata` options as `writeAvro`. Pass `signal` to cancel the write.
Consume the chunks in order and apply backpressure at the destination.

```ts
import { writeAvroStream } from 'avro-type';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import { createWriteStream } from 'node:fs';

await pipeline(Readable.from(writeAvroStream(schema, records)), createWriteStream('items.avro'));
```

## Encode individual datums

Compile a schema once to encode and decode its binary datums.

```ts
import { compileAvroDatum } from 'avro-type';

const datum = compileAvroDatum({
  type: 'record',
  name: 'Item',
  fields: [{ name: 'name', type: 'string' }],
});
const bytes = datum.encode({ name: 'item-1' });
const item = datum.decode(bytes);
```

The bytes contain the datum alone and can be used in messaging formats that
provide their own schema framing. Decoding checks the entire supplied byte range.

## Read a file

Call `readAvro(bytes, options?)` with a `Uint8Array`. The result has four properties.

| Property | What you get |
| --- | --- |
| `schema` | The Avro schema stored by the writer |
| `codec` | The file's compression codec |
| `metadata` | A map of keys to `Uint8Array` values |
| `records` | A synchronous iterable of decoded values |

The reader checks the header when you call `readAvro`. It checks and decodes each block as you iterate. Keep the input bytes intact while reading. Each record has type `unknown` in TypeScript because its shape comes from the file. Validate the fields you need before using them.

Pass `readerSchema` to either `readAvro` or `streamAvro` to resolve older files
into a newer schema. Resolution applies field aliases, defaults and supported
type promotions. The returned file's `schema` remains the writer's schema.
When both schemas declare a valid `decimal`, their precision and scale must
match. An omitted scale means zero. You can still read the underlying
`bytes` or `fixed` without a decimal annotation.

Records, enums and fixed types can move between namespaces while keeping
their short names. Within a union, a matching full name or reader alias
preserves the identity of branches such as `billing.Event` and `audit.Event`.

Union defaults use the first branch that matches the JSON value, including
inside arrays, maps and records. For `["long", "string"]`, a default of
`"00123"` stays a string and `123` becomes `123n`. A decimal string can also
supply an exact 64-bit default for `long` or `["null", "long"]`.

```ts
const file = readAvro(bytes, {
  readerSchema: {
    type: 'record', name: 'Item',
    fields: [
      { name: 'name', type: 'string' },
      { name: 'active', type: 'boolean', default: true },
    ],
  },
});
```

When a metadata value was written as text, decode it with `TextDecoder`.

```ts
import { readAvro, writeAvro } from 'avro-type';

const bytes = writeAvro('string', ['item-1'], {
  metadata: { source: 'sample-data' },
});

const source = readAvro(bytes).metadata.source;
if (source) {
  console.log(new TextDecoder().decode(source)); // sample-data
}
```

## Stream a file

Call `streamAvro(source, options?)` with bytes or a range reader. Use
`for await...of` to process records as blocks become available. A
`RangeSource` provides the file length in bytes as `size` and returns exactly
`length` bytes from `readRange(offset, length, signal?)`. The same interface
works with Arrow IPC and Parquet. Avro also accepts `read(start, end, signal?)`
with an exclusive end. When both methods are available, Avro uses `readRange`.

The reader fetches up to 20 bytes of the next block with the current payload.
This covers the two variable-length integers for the record count and block
size, so a remote reader can usually fetch each block in one request.

### Browser file

```ts
import { streamAvro } from 'avro-type';

export async function printBrowserFile(file: File, signal: AbortSignal) {
  const source = {
    size: file.size,
    async readRange(offset: number, length: number) {
      return new Uint8Array(await file.slice(offset, offset + length).arrayBuffer());
    },
  };

  for await (const record of streamAvro(source, { signal })) {
    console.log(record);
  }
}
```

### Node.js file

```ts
import { open } from 'node:fs/promises';
import { streamAvro } from 'avro-type';

export async function printNodeFile(path: string, signal: AbortSignal) {
  const file = await open(path, 'r');
  try {
    const { size } = await file.stat();
    const source = {
      size,
      async readRange(start: number, length: number, readSignal?: AbortSignal) {
        const bytes = new Uint8Array(length);
        let loaded = 0;
        while (loaded < bytes.length) {
          readSignal?.throwIfAborted();
          const { bytesRead } = await file.read(
            bytes, loaded, bytes.length - loaded, start + loaded,
          );
          if (bytesRead === 0) throw new Error('Unexpected end of file');
          loaded += bytesRead;
        }
        return bytes;
      },
    };

    for await (const record of streamAvro(source, { signal })) {
      console.log(record);
    }
  } finally {
    await file.close();
  }
}
```

Pass an `AbortController`'s signal to cancel iteration. If your storage API accepts a signal, pass the signal from `readRange` through to cancel an in-flight request as well. The stream yields records. Use `readAvro` when you need the file header and already have the bytes.

## Write a file

Call `writeAvro(schema, records, options?)` with an Avro schema and an iterable such as an array. The function returns the complete file as a `Uint8Array`.

| Avro type | JavaScript value |
| --- | --- |
| `int`, `float`, `double` | `number` |
| `long` | `bigint` |
| `bytes`, `fixed` | `Uint8Array` |
| `string`, `enum` | `string` |
| `boolean`, `null` | `boolean`, `null` |
| `record` | Object with string keys |
| `map` | Object or JavaScript `Map` with string keys |
| `array` | Array or numeric typed array with matching item types |

When writing `fixed` values, match the size declared in the schema. Node.js
`Buffer` values also work because they extend `Uint8Array`.

Use well-formed Unicode for strings, map keys and text metadata. The writer
reports `INVALID_ARGUMENT` for an unpaired surrogate. Both readers check UTF-8
and report `CORRUPT_DATA` for malformed text, including fields skipped by a reader
schema and `bytes` promoted to `string`. A leading U+FEFF and a literal U+FFFD
round-trip exactly. Choose `bytes` or `fixed` for arbitrary binary data.

For numeric arrays, pass a typed view directly, such as a `Float64Array` for
`double` or a `BigInt64Array` for `long`. Union schemas with a `bytes` or
`fixed` branch treat `Uint8Array` as binary. Decoded arrays are JavaScript arrays.

Logical types use the underlying Avro value. For example, a `date` uses an `int` for the number of days since 1970-01-01. Use strings for custom metadata and keep keys starting with `avro.` for the file format.

Use the decimal helpers to convert exact decimal strings to and from Avro
`bytes` or `fixed` values. Supply the schema precision and scale. For `fixed`,
also supply its byte size.

```ts
import { encodeAvroDecimal, decodeAvroDecimal } from 'avro-type';

const options = { precision: 12, scale: 2 };
const bytes = encodeAvroDecimal('-123.45', options);
console.log(decodeAvroDecimal(bytes, options)); // '-123.45'
```

The helpers preserve exact values and accept additional trailing fractional
zeros when the value fits the requested scale.

The default codec is `deflate`. To choose a different codec, pass `{ codec: 'snappy' }`, `{ codec: 'zstandard' }`, or `{ codec: 'null' }`. The `null` codec stores the original block bytes. Both readers also support `bzip2` and `xz`.

### Optional fields and unions

Use a union such as `['null', 'string']` for a value that can be null or a string. Pass the value directly.

```ts
import { readAvro, writeAvro } from 'avro-type';

const bytes = writeAvro(['null', 'string'], [null, 'item-1']);
console.log([...readAvro(bytes).records]); // [null, 'item-1']
```

When two branches use the same JavaScript type, identify the branch with an object containing one key. For example, `int` and `double` both use `number`, so pass `{ int: 42 }` or `{ double: 42 }`. The reader returns values under the same branch keys.

## Read limits

Pass `{ readLimits: { ... } }` to either reader. For example, use `readAvro(bytes, { readLimits: { avroDecodedBlockBytes: 8 * 1024 * 1024 } })` to allow up to 8 MiB of decoded data per block.

| Option | Limits |
| --- | --- |
| `avroStoredBlockBytes` | Bytes stored in one block |
| `avroDecodedBlockBytes` | Bytes after decompressing one block |
| `avroBlockRecords` | Records in one block |
| `avroCollectionItems` | Total array items and map entries in one record, including reader schema defaults |

`streamAvro` also accepts `maxHeaderBytes` alongside `readLimits`. Its default is 1 MiB.
