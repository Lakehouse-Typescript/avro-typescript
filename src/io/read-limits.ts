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

export function readLimit(
  value: number | undefined,
  fallback: number,
  name: string,
): number {
  if (value === undefined) {
    return fallback;
  }
  if (!Number.isSafeInteger(value) || value < 1) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      `${name} must be a positive safe integer`,
    );
  }
  return value;
}

/** A read budget was exceeded. For incremental reads, actual is the first known excess. */
export class AvroReadLimitError extends IcebergError<'DATA_SIZE_LIMIT'> {
  constructor(
    readonly resource: string,
    readonly actual: number | bigint,
    readonly limit: number,
    readonly unit: string,
  ) {
    super('DATA_SIZE_LIMIT', `${resource} limit exceeded (${actual} ${unit}, limit ${limit} ${unit})`);
    this.name = 'AvroReadLimitError';
  }
}

export function checkReadLimit(
  actual: number | bigint,
  limit: number,
  resource: string,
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
): error is AvroReadLimitError & { readonly resource: Value };
export function isAvroReadLimitError(
  error: unknown, ...resources: AvroReadLimitError['resource'][]
): error is AvroReadLimitError;
export function isAvroReadLimitError(
  error: unknown, ...resources: AvroReadLimitError['resource'][]
): error is AvroReadLimitError {
  return error instanceof AvroReadLimitError &&
    (resources.length === 0 || resources.includes(error.resource));
}
