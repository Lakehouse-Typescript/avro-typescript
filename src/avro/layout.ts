import { IcebergError } from '../errors.js';
import { array, integer, isArray, string } from '../metadata/values.js';
import { readAvroCollection } from './datum.js';
import type { AvroCursor, AvroWriter, EncodedAvroDatum } from './datum.js';
import {
  avroNamePattern,
  type AvroNode,
  type AvroPrimitive,
} from './schema.js';
import { decodeAvroBoolean, readInt } from './wire-cursor.js';

export type ReadDatum = (cursor: AvroCursor) => unknown;

interface Codec {
  readonly logicalType?: string;
  readonly read: ReadDatum;
  readonly skip: (cursor: AvroCursor) => void;
  readonly write: (writer: AvroWriter, value: unknown) => void;
}

interface Scalar extends Codec {
  readonly kind: AvroPrimitive;
}

export interface Named {
  readonly name: string;
  readonly aliases: readonly string[];
}

interface Fixed extends Named, Codec {
  readonly kind: 'fixed';
  readonly size: number;
}

interface Enum extends Named, Codec {
  readonly kind: 'enum';
  readonly symbols: readonly string[];
  readonly defaultSymbol: string | undefined;
}

export interface RecordField {
  readonly name: string;
  readonly aliases: readonly string[];
  readonly layout: Layout;
  initial: EncodedAvroDatum | undefined;
}

export interface RecordLayout extends Named, Codec {
  readonly kind: 'record';
  readonly fields: readonly RecordField[];
  readonly create: () => Record<string, unknown>;
}

interface ArrayLayout extends Codec {
  readonly kind: 'array';
  readonly items: Layout;
}

interface MapLayout extends Codec {
  readonly kind: 'map';
  readonly values: Layout;
}

export interface UnionLayout extends Codec {
  readonly kind: 'union';
  readonly branches: readonly Layout[];
  readonly wrap: (branch: number, value: unknown) => unknown;
}

export type Layout =
  | Scalar
  | Fixed
  | Enum
  | RecordLayout
  | ArrayLayout
  | MapLayout
  | UnionLayout;

export type ArrayProjection = ReadonlyMap<object, ReadDatum>;

export function invalidDatum(expected: string): never {
  throw new IcebergError('INVALID_ARGUMENT', 'Invalid Avro ' + expected);
}

function corruptDatum(expected: string): never {
  throw new IcebergError('CORRUPT_DATA', 'Invalid Avro ' + expected);
}

function noValue(): void {}

const isNumber = (value: unknown): value is number => typeof value === 'number';
const isInt = (value: unknown): value is number =>
  isNumber(value) && (value | 0) === value;
const isLong = (value: unknown): value is bigint =>
  typeof value === 'bigint' && BigInt.asIntN(64, value) === value;
const isString = (value: unknown): value is string => typeof value === 'string';
const isBoolean = (value: unknown): value is boolean =>
  typeof value === 'boolean';
const isNull = (value: unknown): value is null => value === null;

function scalar<Value>(
  kind: AvroPrimitive,
  read: (cursor: AvroCursor) => Value,
  skip: Codec['skip'],
  isValid: (value: unknown) => value is Value,
  write: (writer: AvroWriter, value: Value) => void,
): Scalar {
  return {
    kind,
    read,
    skip,
    write(writer, value) {
      if (!isValid(value)) {
        invalidDatum(kind);
      }
      write(writer, value);
    },
  };
}

const skipLong: Codec['skip'] = (cursor) => cursor.skipLong();
const skipBytes: Codec['skip'] = (cursor) => cursor.skipBytes();

export const longLayout = scalar(
  'long', (cursor) => cursor.long(), skipLong, isLong,
  (writer, value) => writer.long(value),
);

export const primitives: ReadonlyMap<string, Scalar> = new Map([
  ['null', scalar('null', () => null, noValue, isNull, noValue)],
  ['boolean', scalar(
    'boolean', (cursor) => decodeAvroBoolean(cursor.byte()),
    (cursor) => {
      decodeAvroBoolean(cursor.byte());
    },
    isBoolean, (writer, value) => writer.byte(Number(value)),
  )],
  ['int', scalar(
    'int', readInt, readInt, isInt,
    (writer, value) => writer.int(value),
  )],
  ['long', longLayout],
  ['float', scalar(
    'float', (cursor) => cursor.float(), (cursor) => cursor.skip(4),
    isNumber, (writer, value) => writer.float(value),
  )],
  ['double', scalar(
    'double', (cursor) => cursor.double(), (cursor) => cursor.skip(8),
    isNumber, (writer, value) => writer.double(value),
  )],
  ['bytes', scalar(
    'bytes', (cursor) => cursor.readBytes(), skipBytes,
    (value): value is Uint8Array => value instanceof Uint8Array,
    (writer, value) => writer.bytes(value),
  )],
  ['string', scalar(
    'string', (cursor) => cursor.readString(), (cursor) => cursor.skipString(), isString,
    (writer, value) => writer.string(value),
  )],
]);

export function setAvroField(
  record: Record<string, unknown>,
  name: string,
  value: unknown,
): void {
  if (name === '__proto__') {
    Object.defineProperty(record, name, {
      value, writable: true, enumerable: true, configurable: true,
    });
  } else {
    record[name] = value;
  }
}

export function isRecordValue(
  value: unknown,
): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !isArray(value);
}

export function readAvroArray(cursor: AvroCursor, read: ReadDatum): unknown[] {
  const result: unknown[] = [];
  readAvroCollection(cursor, () => result.push(read(cursor)));
  return result;
}

export function readAvroMap(
  cursor: AvroCursor,
  read: ReadDatum,
): Record<string, unknown> {
  const result: Record<string, unknown> = {};
  readAvroCollection(cursor, () => {
    const name = cursor.readString();
    setAvroField(result, name, read(cursor));
  });
  return result;
}

function isArrayInput(value: unknown): value is ArrayLike<unknown> {
  return isArray(value) || (ArrayBuffer.isView(value) && 'length' in value);
}

function fixedItemSkip(items: Layout) {
  // Only these kinds accept every bit pattern and contain no nested items.
  switch (items.kind) {
    case 'null': return { bytesPerItem: 0 };
    case 'float': return { bytesPerItem: 4 };
    case 'double': return { bytesPerItem: 8 };
    case 'fixed': return { bytesPerItem: items.size };
  }
}

// Avro stores floating-point items in little-endian IEEE 754 order.
const littleEndian = new Uint8Array(new Uint16Array([1]).buffer)[0] === 1;

function readFloatArray(cursor: AvroCursor, width: 4 | 8): number[] {
  const values: number[] = [];
  const bytes = cursor.buf;
  readAvroCollection(cursor, {
    bytesPerItem: width,
    readBlock(offset, count) {
      // The collection count and byte range have already been checked.
      const view = new DataView(bytes.buffer, bytes.byteOffset + offset, count * width);
      const start = values.length;
      values.length += count;
      if (width === 4) {
        for (let i = 0; i < count; i++) values[start + i] = view.getFloat32(i * 4, true);
      } else {
        for (let i = 0; i < count; i++) values[start + i] = view.getFloat64(i * 8, true);
      }
    },
  });
  return values;
}

export function arrayLayout(
  items: Layout,
  projected: ReadDatum | undefined,
): ArrayLayout {
  const skip = fixedItemSkip(items);
  const width = items.kind === 'float' ? 4 : items.kind === 'double' ? 8 : undefined;
  const layout: ArrayLayout = {
    kind: 'array',
    items,
    read: projected ?? ((cursor) => {
      // Small, single-byte zigzag counts cost less to read one item at a time.
      if (width && (cursor.buf[cursor.pos] ?? 0) >= 32) return readFloatArray(cursor, width);
      return readAvroArray(cursor, items.read);
    }),
    skip(cursor) {
      readAvroCollection(cursor, skip ?? (() => items.skip(cursor)));
    },
    write(writer, value) {
      if (!isArrayInput(value)) {
        invalidDatum('array');
      }
      // A getter can mutate the array. Write exactly the declared block count.
      const length = value.length;
      if (length) {
        writer.collectionCount(length);
        if (littleEndian && (
          (items.kind === 'float' && value instanceof Float32Array) ||
          (items.kind === 'double' && value instanceof Float64Array)
        )) {
          writer.fixed(new Uint8Array(value.buffer, value.byteOffset, value.byteLength));
        } else {
          for (let index = 0; index < length; index++) {
            items.write(writer, value[index]);
          }
        }
      }
      writer.int(0);
    },
  };
  return layout;
}

export function mapLayout(values: Layout): MapLayout {
  return {
    kind: 'map',
    values,
    read: (cursor) => readAvroMap(cursor, values.read),
    skip(cursor) {
      readAvroCollection(cursor, () => {
        cursor.skipString();
        values.skip(cursor);
      });
    },
    write(writer, value) {
      let entries: [string, unknown][];
      if (value instanceof Map) {
        entries = [];
        for (const [key, item] of value) {
          if (typeof key !== 'string') invalidDatum('map key');
          entries.push([key, item]);
        }
      } else if (isRecordValue(value) &&
        Object.prototype.toString.call(value) === '[object Object]') {
        entries = Object.entries(value);
      } else {
        return invalidDatum('map');
      }
      if (entries.length) {
        writer.collectionCount(entries.length);
        for (const [key, item] of entries) {
          writer.string(key);
          values.write(writer, item);
        }
      }
      writer.int(0);
    },
  };
}

export function fixedLayout(named: Named, schema: AvroNode): Fixed {
  const size = integer(schema.size, 'Avro fixed size');
  if (size < 1) {
    invalidDatum('fixed size');
  }
  return {
    ...named,
    kind: 'fixed',
    size,
    read: (cursor) => cursor.binary(size),
    skip: (cursor) => cursor.skip(size),
    write(writer, value) {
      if (!(value instanceof Uint8Array) || value.length !== size) {
        invalidDatum('fixed value');
      }
      writer.fixed(value);
    },
  };
}

export function enumLayout(named: Named, schema: AvroNode): Enum {
  const symbols = array(schema.symbols, 'Avro enum symbols').map(
    (symbol) => string(symbol, 'Avro enum symbol'),
  );
  const indexes = new Map(symbols.map((symbol, index) => [symbol, index]));
  if (!symbols.length || indexes.size !== symbols.length ||
    symbols.some((symbol) => !avroNamePattern.test(symbol))) {
    invalidDatum('enum symbols');
  }
  const defaultSymbol = typeof schema.default === 'string'
    ? schema.default
    : undefined;
  if (defaultSymbol !== undefined && !indexes.has(defaultSymbol)) {
    invalidDatum('enum default');
  }
  const read = (cursor: AvroCursor) =>
    symbols[cursor.readLong()] ?? corruptDatum('enum index');
  return {
    ...named,
    kind: 'enum',
    symbols,
    defaultSymbol,
    read,
    skip: read,
    write(writer, value) {
      const index = isString(value) ? indexes.get(value) : undefined;
      if (index === undefined) {
        invalidDatum('enum symbol');
      }
      writer.int(index);
    },
  };
}

function namedRecordFactory(named: Named) {
  class RecordValue {
    [name: string]: unknown;
  }
  Object.defineProperty(RecordValue, 'name', {
    value: named.name.slice(named.name.lastIndexOf('.') + 1),
    configurable: true,
  });
  return (): Record<string, unknown> => new RecordValue();
}

export function recordLayout(
  named: Named,
  fields: RecordField[],
  plainRecords = false,
): RecordLayout {
  const create = plainRecords ? () => ({}) : namedRecordFactory(named);
  return {
    ...named,
    kind: 'record',
    fields,
    create,
    read(cursor) {
      const record = create();
      for (const field of fields) {
        setAvroField(record, field.name, field.layout.read(cursor));
      }
      return record;
    },
    skip(cursor) {
      for (const field of fields) {
        field.layout.skip(cursor);
      }
    },
    write(writer, value) {
      if (!isRecordValue(value)) {
        invalidDatum('record');
      }
      for (const { name, layout, initial } of fields) {
        const current = Object.hasOwn(value, name) ? value[name] : undefined;
        if (current === undefined && initial !== undefined) {
          writer.datum(initial);
        } else {
          layout.write(writer, current);
        }
      }
    },
  };
}

export function avroLayoutName(layout: Layout): string {
  return 'name' in layout ? layout.name : layout.kind;
}

function typeBucket(layout: Layout): string {
  switch (layout.kind) {
    case 'int':
    case 'float':
    case 'double':
      return 'number';
    case 'enum':
      return 'string';
    case 'fixed':
      return 'bytes';
    case 'map':
    case 'record':
      return 'object';
    default:
      return layout.kind;
  }
}

function valueBucket(value: unknown, hasBytes: boolean): string {
  if (value === null) {
    return 'null';
  }
  // A byte view retains its binary meaning when both branches are available.
  if (hasBytes && value instanceof Uint8Array) {
    return 'bytes';
  }
  if (isArrayInput(value)) {
    return 'array';
  }
  return typeof value === 'bigint' ? 'long' : typeof value;
}

function unionBranch(name: string): (value: unknown) => unknown {
  class Branch {
    [key: string]: unknown;

    constructor(value: unknown) {
      setAvroField(this, name, value);
    }

    unwrap(): unknown {
      return this[name];
    }

    unwrapped(): unknown {
      return this[name];
    }
  }
  return (value) => new Branch(value);
}

export function unionLayout(branches: readonly Layout[]): UnionLayout {
  const names = new Map(branches.map((type, i) => [avroLayoutName(type), i]));
  if (!branches.length || names.size !== branches.length) {
    invalidDatum('union branches');
  }
  const buckets = new Map(branches.map((type, i) => [typeBucket(type), i]));
  const hasBytes = buckets.has('bytes');
  const wrapped = buckets.size !== branches.length;
  const wrappers = wrapped
    ? branches.map((type) => type.kind === 'null'
      ? undefined
      : unionBranch(avroLayoutName(type)),
    )
    : [];
  const wrap: UnionLayout['wrap'] = (index, value) => {
    const branch = branches[index];
    if (branch === undefined) {
      return corruptDatum('union index');
    }
    const create = wrappers[index];
    return create ? create(value) : value;
  };
  let read: ReadDatum = (cursor) => {
    const index = cursor.readLong();
    const branch = branches[index] ?? corruptDatum('union index');
    return wrap(index, branch.read(cursor));
  };
  const [first, second] = branches;
  if (branches.length === 2 && first && second) {
    const nullIndex = first.kind === 'null' ? 0 : 1;
    const value = nullIndex === 0 ? second : first;
    if (branches[nullIndex]?.kind === 'null') {
      const valueIndex = 1 - nullIndex;
      read = (cursor) => {
        const index = cursor.readLong();
        if (index === nullIndex) {
          return null;
        }
        if (index === valueIndex) {
          return value.read(cursor);
        }
        return corruptDatum('union index');
      };
    }
  }
  return {
    kind: 'union',
    branches,
    wrap,
    read,
    skip(cursor) {
      const branch = branches[cursor.readLong()] ?? corruptDatum('union index');
      branch.skip(cursor);
    },
    write(writer, value) {
      let index: number | undefined;
      if (!wrapped || value === null) {
        index = buckets.get(valueBucket(value, hasBytes));
      } else if (isRecordValue(value)) {
        const keys = Object.keys(value);
        const key = keys[0];
        if (key !== undefined && keys.length === 1) {
          index = names.get(key);
          value = value[key];
        }
      }
      const branch = index === undefined ? undefined : branches[index];
      if (branch === undefined || index === undefined) {
        return invalidDatum('union value');
      }
      writer.int(index);
      branch.write(writer, value);
    },
  };
}
