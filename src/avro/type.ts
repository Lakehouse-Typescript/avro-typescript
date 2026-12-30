import { IcebergError } from '../errors.js';
import { AvroCursor, AvroWriter } from './datum.js';
import { compileLayout } from './compile-layout.js';
import type { AvroRecordReuseSlot } from './record-readers.js';
import {
  avroLayoutName,
  longLayout,
  readAvroArray,
  readAvroMap,
  setAvroField,
} from './layout.js';
import type {
  ArrayProjection,
  Layout,
  ReadDatum,
  RecordField,
  RecordLayout,
} from './layout.js';
import { validateAvroSchema, type AvroSchema } from './schema.js';
import { TruncatedAvroRecord } from './wire-cursor.js';
import { checkAvroUtf8 } from './text.js';

export { readAvroCollection } from './datum.js';
export type { AvroCursor as AvroArrayCursor } from './datum.js';

interface DecodedDatum {
  readonly value: unknown;
  readonly offset: number;
}

export const skippedAvroRow = Symbol('skipped Avro row');

export class AvroDatumType {
  constructor(private readonly layout: Layout) {}

  createResolver(writer: AvroDatumType, strictLogicalTypes = false): ReadDatum {
    return new Resolver(strictLogicalTypes).build(this.layout, writer.layout);
  }

  recordReader(resolver?: ReadDatum): ReadDatum {
    return resolver ?? this.layout.read;
  }

  createFilteringReader(
    skip: (cursor: AvroCursor) => boolean,
    resolver?: ReadDatum,
  ): ReadDatum {
    const read = this.recordReader(resolver);
    return (cursor) => cursor.skipIf(skip) ? skippedAvroRow : read(cursor);
  }

  toBuffer(value: unknown, collectionItems?: number): Buffer {
    const writer = new AvroWriter(collectionItems);
    this.writeTo(writer, value);
    return writer.finish();
  }

  writeTo(writer: AvroWriter, value: unknown): void {
    this.layout.write(writer, value);
  }

  fromBuffer(bytes: Buffer, resolver?: ReadDatum): unknown {
    const { offset, value } = this.decode(bytes, 0, resolver);
    if (offset < 0) {
      throw new TruncatedAvroRecord();
    }
    if (offset !== bytes.length) {
      throw new IcebergError(
        'CORRUPT_DATA',
        'Unexpected data after Avro datum',
      );
    }
    return value;
  }

  decode(
    bytes: Buffer,
    offset = 0,
    resolver?: ReadDatum,
    collectionItems?: number,
  ): DecodedDatum {
    const cursor = new AvroCursor(bytes, offset, collectionItems);
    try {
      const read = resolver ?? this.layout.read;
      const value = read(cursor);
      return cursor.isValid()
        ? { value, offset: cursor.pos }
        : { value: undefined, offset: -1 };
    } catch (error) {
      if (error instanceof TruncatedAvroRecord) {
        return { value: undefined, offset: -1 };
      }
      throw error;
    }
  }
}

export const longType = new AvroDatumType(longLayout);

export function compile(schema: AvroSchema, plainRecords = false): AvroDatumType {
  validateAvroSchema(schema);
  return new AvroDatumType(compileLayout(schema, { plainRecords }));
}

export function compileAvroArrayProjection(
  schema: AvroSchema,
  arrays: ArrayProjection,
  reuse?: ReadonlyMap<object, AvroRecordReuseSlot>,
): AvroDatumType {
  return new AvroDatumType(compileLayout(schema, {
    omitDefaults: true, projections: arrays, reuse,
  }));
}

export function compileCheckedSchema(
  schema: AvroSchema,
  omitFieldDefaults = false,
): AvroDatumType {
  return new AvroDatumType(compileLayout(schema, { omitDefaults: omitFieldDefaults }));
}

function schemaDescription(layout: Layout): string {
  const name = avroLayoutName(layout);
  return layout.logicalType ? `${name} ${layout.logicalType}` : name;
}

function resolutionError(reader: Layout, writer: Layout): string {
  return 'Cannot resolve Avro schema ' + schemaDescription(writer) + ' as ' + schemaDescription(reader);
}

class IncompatibleSchema extends IcebergError<'INVALID_ARGUMENT'> {
  constructor(reader: Layout, writer: Layout) {
    super('INVALID_ARGUMENT', resolutionError(reader, writer));
  }
}

type RecordOperation = (cursor: AvroCursor, record: Record<string, unknown>) => void;

type NamedLayout = Extract<Layout, { name: string }>;

function shortName(name: string): string {
  return name.slice(name.lastIndexOf('.') + 1);
}

function namedMatch(reader: NamedLayout, writer: NamedLayout): boolean {
  return shortName(reader.name) === shortName(writer.name) ||
    reader.aliases.includes(writer.name);
}

function readerBranches(branches: readonly Layout[], writer: Layout) {
  if (!('name' in writer)) return branches.entries();
  // Keep distinct branches such as billing.Event and audit.Event separate
  // when a qualified name or an explicit reader alias identifies the writer.
  const qualified = [...branches.entries()].filter(([, branch]) =>
    branch.kind === writer.kind && 'name' in branch &&
    (branch.name === writer.name || branch.aliases.includes(writer.name)),
  );
  return qualified.length ? qualified : branches.entries();
}

class Resolver {
  private readonly cache = new Map<Layout, Map<Layout, ReadDatum>>();
  private readonly trail: Array<[Map<Layout, ReadDatum>, Layout]> = [];

  constructor(private readonly strictLogicalTypes: boolean) {}

  private resolved(reader: Layout, writer: Layout, read: ReadDatum): ReadDatum {
    const from = writer.logicalType, to = reader.logicalType;
    if (from && to && from !== to) {
      // A selected physical branch must retain its units even when another branch is nullable.
      if (this.strictLogicalTypes) {
        throw new IcebergError('INVALID_ARGUMENT', resolutionError(reader, writer));
      }
      if (from.startsWith('decimal(') && to.startsWith('decimal(')) {
        throw new IncompatibleSchema(reader, writer);
      }
    }
    return read;
  }

  build(reader: Layout, writer: Layout): ReadDatum {
    let entries = this.cache.get(reader);
    if (entries === undefined) {
      entries = new Map();
      this.cache.set(reader, entries);
    }
    const previous = entries.get(writer);
    if (previous !== undefined) {
      return previous;
    }
    const start = this.trail.length;
    let read: ReadDatum = reader.read;
    const placeholder: ReadDatum = (cursor) => read(cursor);
    entries.set(writer, placeholder);
    this.trail.push([entries, writer]);
    try {
      read = this.bind(reader, writer);
      entries.set(writer, read);
      return read;
    } catch (error) {
      for (const [table, type] of this.trail.splice(start)) {
        table.delete(type);
      }
      throw error;
    }
  }

  private bind(reader: Layout, writer: Layout): ReadDatum {
    if (writer.kind === 'union') {
      const branches = writer.branches.map((branch) => {
        try {
          return this.build(reader, branch);
        } catch (error) {
          if (!(error instanceof IncompatibleSchema)) {
            throw error;
          }
          return undefined;
        }
      });
      if (branches.every((read) => read === undefined)) {
        throw new IncompatibleSchema(reader, writer);
      }
      return (cursor) => {
        const index = cursor.readLong();
        const read = branches[index];
        if (!read) {
          throw new IcebergError('CORRUPT_DATA', 'Invalid Avro union branch');
        }
        return read(cursor);
      };
    }
    if (reader.kind === 'union') {
      for (const [index, branch] of readerBranches(reader.branches, writer)) {
        try {
          const read = this.build(branch, writer);
          return (cursor) => reader.wrap(index, read(cursor));
        } catch (error) {
          if (!(error instanceof IncompatibleSchema)) {
            throw error;
          }
        }
      }
      throw new IncompatibleSchema(reader, writer);
    }
    if (reader.kind === 'record' && writer.kind === 'record') {
      return this.record(reader, writer);
    }
    if (reader.kind === 'array' && writer.kind === 'array') {
      const read = this.build(reader.items, writer.items);
      return (cursor) => readAvroArray(cursor, read);
    }
    if (reader.kind === 'map' && writer.kind === 'map') {
      const read = this.build(reader.values, writer.values);
      return (cursor) => readAvroMap(cursor, read);
    }
    if (reader.kind === 'enum' && writer.kind === 'enum' &&
      namedMatch(reader, writer)) {
      const known = new Set(reader.symbols);
      const symbols = writer.symbols.map((name) =>
        known.has(name) ? name : reader.defaultSymbol,
      );
      return (cursor) => {
        const symbol = symbols[cursor.readLong()];
        if (symbol === undefined) {
          throw new IcebergError('CORRUPT_DATA', 'Invalid Avro enum symbol');
        }
        return symbol;
      };
    }
    if (reader.kind === 'fixed' && writer.kind === 'fixed' &&
      reader.size === writer.size && namedMatch(reader, writer)) {
      return this.resolved(reader, writer, writer.read);
    }
    if (!('name' in reader) && !('name' in writer)) {
      const primitive = promote(reader, writer);
      if (primitive !== undefined) {
        return this.resolved(reader, writer, primitive);
      }
    }
    throw new IncompatibleSchema(reader, writer);
  }

  private record(reader: RecordLayout, writer: RecordLayout): ReadDatum {
    if (!namedMatch(reader, writer)) {
      throw new IncompatibleSchema(reader, writer);
    }
    const byName = new Set(writer.fields.map((field) => field.name));
    const nameToReader = new Map<string, RecordField>();
    const defaults: RecordOperation[] = [];
    for (const field of reader.fields) {
      const source = [field.name, ...field.aliases].find((name) =>
        byName.has(name),
      );
      if (source === undefined) {
        const { initial, layout, name } = field;
        if (initial === undefined) {
          throw new IncompatibleSchema(reader, writer);
        }
        defaults.push((cursor, record) =>
          setAvroField(record, name, layout.read(cursor.defaultCursor(initial))),
        );
        continue;
      }
      if (nameToReader.has(source)) {
        throw new IncompatibleSchema(reader, writer);
      }
      nameToReader.set(source, field);
    }
    let next = 0;
    let reordered = false;
    const operations = writer.fields.map<RecordOperation>((field) => {
      const selected = nameToReader.get(field.name);
      if (selected === undefined) {
        return field.layout.skip;
      }
      if (selected !== reader.fields[next++]) reordered = true;
      const read = this.build(selected.layout, field.layout);
      return (cursor, record) => setAvroField(record, selected.name, read(cursor));
    }).concat(defaults);
    return (cursor) => {
      const record = reader.create();
      // Read in wire order, then apply defaults. Reserve keys only when
      // that order would differ from the reader's property order.
      if (reordered) {
        for (const { name } of reader.fields) setAvroField(record, name, undefined);
      }
      for (const operation of operations) {
        operation(cursor, record);
      }
      return record;
    };
  }
}

function longToFloat(value: bigint): number {
  const small = Number(value);
  if (Number.isSafeInteger(small)) return Math.fround(small);

  // Converting a wide long to double can turn a near tie into an exact tie.
  // Round the original magnitude to 24 significant bits, ties to even.
  const magnitude = value < 0n ? -value : value;
  const width = 64 - Math.clz32(Number(magnitude >> 32n));
  const shift = BigInt(width - 24);
  let significand = magnitude >> shift;
  const remainder = magnitude - (significand << shift);
  const half = 1n << (shift - 1n);
  if (remainder > half || (remainder === half && (significand & 1n) !== 0n)) {
    significand++;
  }
  const result = Number(significand << shift);
  return value < 0n ? -result : result;
}

function promote(reader: Layout, writer: Layout): ReadDatum | undefined {
  if (reader.kind === writer.kind) {
    return writer.read;
  }
  switch (reader.kind) {
    case 'long':
      if (writer.kind === 'int') {
        return (cursor) => BigInt(cursor.int());
      }
      return;
    case 'float':
      if (writer.kind === 'int') {
        return (cursor) => Math.fround(cursor.int());
      }
      if (writer.kind === 'long') {
        return (cursor) => longToFloat(cursor.long());
      }
      return;
    case 'double':
      if (writer.kind === 'int' || writer.kind === 'float') {
        return writer.read;
      }
      if (writer.kind === 'long') {
        return (cursor) => Number(cursor.long());
      }
      return;
    case 'bytes':
      if (writer.kind === 'string') {
        return (cursor) => {
          const bytes = cursor.readBytes();
          checkAvroUtf8(bytes);
          return bytes;
        };
      }
      return;
    case 'string':
      if (writer.kind === 'bytes') {
        return (cursor) => cursor.readString();
      }
  }
}
