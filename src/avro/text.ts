import { isUtf8 } from 'node:buffer';
import { IcebergError } from '../errors.js';

export function checkAvroString(value: string): void {
  if (!value.isWellFormed()) {
    throw new IcebergError('INVALID_ARGUMENT', 'Unpaired surrogate in Avro string');
  }
}

export function checkAvroUtf8(bytes: Uint8Array): void {
  if (!isUtf8(bytes)) {
    throw new IcebergError('CORRUPT_DATA', 'Invalid UTF-8 in Avro string');
  }
}

export function decodeAvroText(bytes: Buffer, start = 0, end = bytes.length): string {
  const text = bytes.toString('utf8', start, end);
  // Buffer replaces malformed sequences with U+FFFD. Check the original bytes
  // only when that character occurs, since it can also be legitimate text.
  if (text.includes('\ufffd')) checkAvroUtf8(bytes.subarray(start, end));
  return text;
}
