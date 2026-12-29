import { compile } from './avro/type.js';
import type { AvroSchema } from './avro/schema.js';

/** A compiled codec for individual binary datums. */
export interface AvroDatum {
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array): unknown;
}

export interface AvroDatumOptions {
  /** Resolve decoded values into this schema. Encoding always uses the writer schema. */
  readerSchema?: AvroSchema;
}

export function compileAvroDatum(writerSchema: AvroSchema): AvroDatum;
export function compileAvroDatum(writerSchema: AvroSchema, options?: AvroDatumOptions): AvroDatum;
export function compileAvroDatum(
  writerSchema: AvroSchema,
  { readerSchema }: AvroDatumOptions = {},
): AvroDatum {
  const writer = compile(writerSchema);
  const reader = readerSchema === undefined ? writer : compile(readerSchema);
  const resolver = reader === writer ? undefined : reader.createResolver(writer);
  return {
    encode(value) {
      return writer.toBuffer(value);
    },
    decode(bytes) {
      const view = Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      return reader.fromBuffer(view, resolver);
    },
  };
}
