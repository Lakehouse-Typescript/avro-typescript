import { IcebergError } from '../errors.js';
import { decimalName } from './decimal.js';
import type { AvroNode, AvroSchema } from './schema.js';

export interface ResolutionOptions {
  /** Resolve the writer schema into this reader schema. */
  readerSchema?: AvroSchema;
  /** Check matching logical annotations when both sides declare them. */
  strictLogicalTypes?: boolean;
}

export function checkLogicalTypes(strict: boolean | undefined): void {
  if (strict !== undefined && typeof strict !== 'boolean') {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a boolean for strictLogicalTypes');
  }
}

// Unknown annotations and annotations on the wrong physical type keep Avro's storage semantics.
export function logicalName(schema: AvroNode): string | undefined {
  const { logicalType, type, size } = schema;
  switch (logicalType) {
    case 'decimal': return type === 'bytes' || type === 'fixed' ? decimalName(schema) : undefined;
    case 'big-decimal': return type === 'bytes' ? logicalType : undefined;
    case 'uuid': return type === 'string' || (type === 'fixed' && size === 16) ? logicalType : undefined;
    case 'duration': return type === 'fixed' && size === 12 ? logicalType : undefined;
    case 'date':
    case 'time-millis': return type === 'int' ? logicalType : undefined;
    case 'time-micros':
    case 'time-nanos':
    case 'timestamp-millis':
    case 'timestamp-micros':
    case 'timestamp-nanos':
    case 'local-timestamp-millis':
    case 'local-timestamp-micros':
    case 'local-timestamp-nanos': return type === 'long' ? logicalType : undefined;
    default: return undefined;
  }
}
