import { checkLogicalTypes, type ResolutionOptions } from './avro/logical.js';
import { compile } from './avro/type.js';
import type { AvroField, AvroSchema } from './avro/schema.js';
import { IcebergError } from './errors.js';

type Scalar<Name> =
  Name extends 'null' ? null :
  Name extends 'boolean' ? boolean :
  Name extends 'int' | 'float' | 'double' ? number :
  Name extends 'long' ? bigint :
  Name extends 'bytes' ? Uint8Array :
  Name extends 'string' ? string : unknown;

// A name chosen at runtime supplies one field, even when its type lists several candidates.
type FixedName<Name extends string, All extends string = Name> = Name extends unknown
  ? [All] extends [Name] ? Record<never, never> extends Record<Name, unknown> ? never : Name : never
  : never;
// Only the tuple's fixed positions guarantee a field when a list is spread.
type FixedSuffix<Fields extends readonly AvroField[], Found extends string = never> =
  Fields extends readonly [...infer Rest extends AvroField[], infer Last extends AvroField]
    ? FixedSuffix<Rest, Found | FixedName<Last['name']>> : Found;
type FixedFields<Fields extends readonly AvroField[]> = {
  [I in keyof Fields & `${number}`]: FixedName<Fields[I]['name']>
}[keyof Fields & `${number}`] | (number extends Fields['length'] ? FixedSuffix<Fields> : never);
type RecordValue<Fields extends readonly AvroField[], Depth extends unknown[]> =
  Fields extends unknown ?
    string extends Fields[number]['name'] ? Record<string, unknown> :
    { [F in Fields[number] as F['name']]: Decoded<F['type'], Depth> } extends infer Row
      ? keyof Row extends FixedFields<Fields> ? Row : Partial<Row> & Pick<Row, keyof Row & FixedFields<Fields>>
      : never : never;

type NullSchema = 'null' | { type: 'null' };
type Decoded<S, D extends unknown[]> =
  D['length'] extends 6 ? unknown :
  S extends readonly [NullSchema, infer T] | readonly [infer T, NullSchema] ? Decoded<T, [...D, 0]> | null :
  S extends { type: 'record' | 'error'; fields: infer F extends readonly AvroField[] }
    ? RecordValue<F, [...D, 0]> :
  S extends { type: 'array'; items: infer I } ? Decoded<I, [...D, 0]>[] :
  S extends { type: 'map'; values: infer V } ? Partial<Record<string, Decoded<V, [...D, 0]>>> :
  S extends { type: 'fixed' } ? Uint8Array :
  S extends { type: 'enum' } ? string :
  S extends { type: infer N } ? Scalar<N> : Scalar<S>;

/** Physical values for literal schemas. Named references, general unions and deep leaves stay unknown. */
export type AvroValueOf<S extends AvroSchema> = Decoded<S, []>;

/** A compiled codec for individual binary datums. */
export interface AvroDatum<Value = unknown> {
  encode(value: unknown): Uint8Array;
  decode(bytes: Uint8Array): Value;
}

export interface AvroDatumOptions extends ResolutionOptions {
  /** Decode each Avro record as a fresh plain object, including nested records. */
  plainRecords?: boolean;
}

export function compileAvroDatum<const W extends AvroSchema>(writerSchema: W): AvroDatum<AvroValueOf<W>>;
export function compileAvroDatum<const R extends AvroSchema>(
  writerSchema: AvroSchema, options: AvroDatumOptions & { readerSchema: R },
): AvroDatum<AvroValueOf<R>>;
export function compileAvroDatum<const W extends AvroSchema>(
  writerSchema: W, options: AvroDatumOptions & { readerSchema?: never },
): AvroDatum<AvroValueOf<W>>;
export function compileAvroDatum(writerSchema: AvroSchema, options?: AvroDatumOptions): AvroDatum;
export function compileAvroDatum(
  writerSchema: AvroSchema,
  { readerSchema, plainRecords = false, strictLogicalTypes }: AvroDatumOptions = {},
): AvroDatum {
  if (typeof plainRecords !== 'boolean') {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a boolean for plainRecords');
  }
  checkLogicalTypes(strictLogicalTypes);
  const writer = compile(writerSchema, readerSchema === undefined && plainRecords);
  const reader = readerSchema === undefined ? writer : compile(readerSchema, plainRecords);
  const resolver = reader === writer ? undefined : reader.createResolver(writer, strictLogicalTypes);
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
