import { compile } from './avro/type.js';
import type { AvroSchema } from './avro/schema.js';
import { IcebergError } from './errors.js';

/** A compiled codec for individual binary datums. */
export interface AvroDatum {
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array): unknown;
}

export interface AvroDatumOptions {
  /** Resolve decoded values into this schema. Encoding always uses the writer schema. */
  readerSchema?: AvroSchema;
  /** Decode each Avro record as a fresh plain object, including nested records. */
  plainRecords?: boolean;
}

export function compileAvroDatum(writerSchema: AvroSchema): AvroDatum;
export function compileAvroDatum(writerSchema: AvroSchema, options?: AvroDatumOptions): AvroDatum;
export function compileAvroDatum(
  writerSchema: AvroSchema,
  { readerSchema, plainRecords = false }: AvroDatumOptions = {},
): AvroDatum {
  if (typeof plainRecords !== 'boolean') {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a boolean for plainRecords');
  }
  const writer = compile(writerSchema, readerSchema === undefined && plainRecords);
  const reader = readerSchema === undefined ? writer : compile(readerSchema, plainRecords);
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
