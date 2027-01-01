import { IcebergError } from '../errors.js';

export interface AvroReadLimitOptions {
  /** Maximum stored bytes in one Avro object container block. */
  avroStoredBlockBytes?: number;
  /** Maximum decoded bytes in one Avro object container block. */
  avroDecodedBlockBytes?: number;
  /** Maximum records in one Avro object container block. */
  avroBlockRecords?: number;
  /** Maximum array items and map entries per record, including reader defaults. */
  avroCollectionItems?: number;
}

export type AvroReadLimitName = keyof AvroReadLimitOptions | 'maxHeaderBytes';

const limitNames = {
  'Avro header size': 'maxHeaderBytes',
  'Avro stored block size': 'avroStoredBlockBytes',
  'Avro decoded block size': 'avroDecodedBlockBytes',
  'Avro block record count': 'avroBlockRecords',
  'Avro collection item': 'avroCollectionItems',
} as const satisfies Record<string, AvroReadLimitName>;

type LimitResource = keyof typeof limitNames;
type MatchedName<R extends string> = R extends LimitResource
  ? typeof limitNames[R] : AvroReadLimitName | undefined;

const blockLimits = Object.values(limitNames).filter(name => name !== 'maxHeaderBytes');

function isResource(value: string): value is LimitResource {
  return Object.hasOwn(limitNames, value);
}

/** Check the nested readLimits object before opening a file or stream. */
export function validateAvroReadLimits(
  limits: unknown,
): asserts limits is AvroReadLimitOptions | undefined {
  copyReadLimits(limits);
}

export function copyReadLimits(limits: unknown): AvroReadLimitOptions | undefined {
  if (limits === undefined) {
    return;
  }
  if (!limits || typeof limits !== 'object' || Array.isArray(limits)) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a readLimits object');
  }
  for (const key of Object.keys(limits)) {
    if (!blockLimits.some(name => name === key)) {
      throw new IcebergError('INVALID_ARGUMENT', `Unknown read limit: ${key}`);
    }
  }
  const copy: AvroReadLimitOptions = {};
  for (const name of blockLimits) {
    const value: unknown = Reflect.get(limits, name);
    if (value !== undefined) {
      copy[name] = readLimit(value, 1, name);
    }
  }
  return copy;
}

export function readLimit(
  value: unknown,
  fallback: number,
  name: string,
): number {
  if (value === undefined) {
    return fallback;
  }
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${name} must be a positive safe integer`,
    );
  }
  return value;
}

/** A read budget was exceeded. For incremental reads, actual is the first known excess. */
export class AvroReadLimitError extends IcebergError<'DATA_SIZE_LIMIT'> {
  /** The option for a built-in resource. Custom resource labels may leave this undefined. */
  readonly limitName: AvroReadLimitName | undefined;

  constructor(
    readonly resource: string,
    readonly actual: number | bigint,
    readonly limit: number,
    readonly unit: string,
    options?: ErrorOptions,
  ) {
    super('DATA_SIZE_LIMIT', `${resource} limit exceeded (${actual} ${unit}, limit ${limit} ${unit})`, options);
    this.name = 'AvroReadLimitError';
    this.limitName = isResource(resource) ? limitNames[resource] : undefined;
  }
}

export function checkReadLimit(
  actual: number | bigint,
  limit: number,
  resource: LimitResource,
  unit = 'bytes',
): void {
  if (actual > limit) {
    throw new AvroReadLimitError(resource, actual, limit, unit);
  }
}

/** Match AvroReadLimitError and optionally narrow its resource. */
export function isAvroReadLimitError<
  Value extends AvroReadLimitError['resource'],
>(
  error: unknown, resource: Value, ...others: Value[]
): error is AvroReadLimitError & {
  readonly resource: Value;
  readonly limitName: MatchedName<Value>;
};
export function isAvroReadLimitError(
  error: unknown, ...resources: AvroReadLimitError['resource'][]
): error is AvroReadLimitError;
export function isAvroReadLimitError(
  error: unknown, ...resources: AvroReadLimitError['resource'][]
): error is AvroReadLimitError {
  return error instanceof AvroReadLimitError &&
    (resources.length === 0 || resources.includes(error.resource));
}
