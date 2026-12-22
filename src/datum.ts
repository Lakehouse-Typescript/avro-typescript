import { compile } from './avro/type.js';
import type { AvroSchema } from './avro/schema.js';

/** A compiled Avro schema for reading and writing individual binary datums. */
export interface AvroDatum {
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array): unknown;
}

export function compileAvroDatum(schema: AvroSchema): AvroDatum {
  const datum = compile(schema);
  return {
    encode(value) {
      return datum.toBuffer(value);
    },
    decode(bytes) {
      return datum.fromBuffer(Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength));
    },
  };
}
