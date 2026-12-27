import { IcebergError } from '../errors.js';
import type { AvroNode } from './schema.js';

export interface AvroDecimalOptions {
  precision: number;
  scale?: number;
  fixedSize?: number;
}

function decimalError(
  precision: unknown, scale: unknown, fixedSize?: number,
): string | undefined {
  if (typeof precision !== 'number' || typeof scale !== 'number' ||
    !Number.isSafeInteger(precision) || precision < 1 ||
    !Number.isSafeInteger(scale) || scale < 0 || scale > precision) {
    return 'Invalid decimal precision or scale';
  }
  if (fixedSize !== undefined && (
    !Number.isSafeInteger(fixedSize) || !Number.isSafeInteger(fixedSize * 8) ||
    fixedSize < 1 ||
    precision > Math.floor((8 * fixedSize - 1) * Math.log10(2))
  )) {
    return 'Invalid fixed decimal size or precision';
  }
}

// Invalid logical types resolve as their underlying Avro storage type.
export function decimalName(schema: AvroNode): string | undefined {
  const { precision, scale = 0 } = schema;
  const fixedSize = schema.type === 'fixed' ? schema.size : undefined;
  if (!decimalError(precision, scale, fixedSize)) {
    return `decimal(${precision},${scale})`;
  }
}

function decimalOptions(options: AvroDecimalOptions) {
  const { precision, scale = 0, fixedSize } = options;
  const error = decimalError(precision, scale, fixedSize);
  if (error) throw new IcebergError('INVALID_ARGUMENT', error);
  return { precision, scale, fixedSize };
}

/** Encode an exact decimal string as Avro decimal bytes. */
export function encodeAvroDecimal(
  value: string, options: AvroDecimalOptions,
): Uint8Array {
  const { precision, scale, fixedSize } = decimalOptions(options);
  const match = typeof value === 'string'
    ? /^([+-]?)(\d+)(?:\.(\d+))?$/.exec(value) : null;
  if (!match) {
    throw new IcebergError('INVALID_ARGUMENT', 'Expected a decimal string');
  }
  const fraction = match[3] ?? '';
  if (/[^0]/.test(fraction.slice(scale))) {
    throw new IcebergError('INVALID_ARGUMENT', 'Decimal exceeds the requested scale');
  }
  const digits = (match[2]! + fraction.slice(0, scale).padEnd(scale, '0'))
    .replace(/^0+/, '') || '0';
  if (digits.length > precision) {
    throw new IcebergError('INVALID_ARGUMENT', 'Decimal exceeds the requested precision');
  }
  let remaining = BigInt(digits) * (match[1] === '-' ? -1n : 1n);
  const negative = remaining < 0n;
  const bytes: number[] = [];
  while (true) {
    const byte = Number(remaining & 255n);
    bytes.push(byte);
    remaining >>= 8n;
    if ((remaining === 0n && (byte & 128) === 0) ||
      (remaining === -1n && (byte & 128) !== 0)) {
      break;
    }
  }
  const length = fixedSize ?? bytes.length;
  const result = new Uint8Array(length).fill(negative ? 255 : 0);
  result.set(bytes.reverse(), length - bytes.length);
  return result;
}

/** Decode Avro decimal bytes to a string with the declared scale. */
export function decodeAvroDecimal(
  bytes: Uint8Array, options: AvroDecimalOptions,
): string {
  const { precision, scale, fixedSize } = decimalOptions(options);
  if (bytes.length === 0 || (fixedSize !== undefined && bytes.length !== fixedSize)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid decimal byte length');
  }
  let value = 0n;
  for (const byte of bytes) {
    value = (value << 8n) | BigInt(byte);
  }
  if ((bytes[0]! & 128) !== 0) {
    value -= 1n << (8n * BigInt(bytes.length));
  }
  const negative = value < 0n;
  const digits = (negative ? -value : value).toString();
  if (digits.length > precision) {
    throw new IcebergError('CORRUPT_DATA', 'Decimal exceeds the declared precision');
  }
  const padded = digits.padStart(scale + 1, '0');
  const magnitude = scale === 0
    ? padded : `${padded.slice(0, -scale)}.${padded.slice(-scale)}`;
  return negative ? `-${magnitude}` : magnitude;
}
