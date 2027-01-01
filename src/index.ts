import {
  avroBlockLimits, avroBlockPayload, avroChunkEncoder, avroRecordDecoder, decodeAvro, encodeAvro,
  readAvroBlock, readAvroBlockPrefix,
} from './avro/container.js';
import {
  AVRO_SYNC_BYTES, avroHeaderLimit, readAvroHeader,
} from './avro/container-header.js';
import type { AvroHeader } from './avro/container-header.js';
import { AvroChunkReader } from './avro/chunk-reader.js';
import { StreamCancellation } from './avro/stream-cancellation.js';
import type { AvroCodec } from './avro/codec.js';
import { checkLogicalTypes, type ResolutionOptions } from './avro/logical.js';
import type { AvroSchema } from './avro/schema.js';
import { AvroRecordError } from './record-error.js';
import { IcebergError } from './errors.js';
import { checkReadLimit } from './io/read-limits.js';
import type { AvroReadLimitOptions } from './io/read-limits.js';

export type { AvroCodec } from './avro/codec.js';
export {
  decodeAvroDecimal, encodeAvroDecimal, type AvroDecimalOptions,
} from './avro/decimal.js';
export type { AvroField, AvroNode, AvroNonUnionSchema, AvroPrimitive, AvroSchema } from './avro/schema.js';
export type { ResolutionOptions as AvroResolutionOptions } from './avro/logical.js';
export {
  validateAvroReadLimits, type AvroReadLimitName, type AvroReadLimitOptions,
} from './io/read-limits.js';
export { compileAvroDatum, type AvroDatum, type AvroDatumOptions, type AvroValueOf } from './datum.js';

export interface AvroReadOptions extends ResolutionOptions {
  /** Maximum header bytes including the sync marker. Defaults to the input length for buffers and 1 MiB for streams. */
  maxHeaderBytes?: number;
  readLimits?: AvroReadLimitOptions;
}

export interface AvroRecordDecoder<T> {
  decodeRecord: (record: unknown, index: number) => T;
}

/** Buffered reads return one synchronous value per record. */
export type AvroDecodedReadOptions<T> = AvroReadOptions &
  AvroRecordDecoder<Exclude<T, PromiseLike<unknown>>>;

/** Stream readers await each decoder before advancing to the next record. */
export type AvroDecodedStreamOptions<T> = AvroStreamOptions & AvroRecordDecoder<T | PromiseLike<T>>;

type OptionalDecoder = { decodeRecord?: AvroRecordDecoder<unknown>['decodeRecord'] | undefined };

function checkDecoder(decode: unknown): void {
  if (decode !== undefined && typeof decode !== 'function') {
    throw new IcebergError('INVALID_ARGUMENT', 'decodeRecord must be a function');
  }
}

function checkedRecord<T>(decode: AvroRecordDecoder<T>['decodeRecord'], row: unknown, index: number): T {
  try {
    const value = decode(row, index);
    if (value !== null && (typeof value === 'object' || typeof value === 'function') &&
      typeof Reflect.get(value, 'then') === 'function') {
      // Observe a rejected promise before reporting the synchronous API mismatch.
      void Promise.resolve(value).catch(() => {});
      throw new TypeError('readAvro requires a synchronous decodeRecord. Use streamAvro for async decoders.');
    }
    return value;
  } catch (cause) {
    throw new AvroRecordError(index, cause);
  }
}

export interface AvroFile<T = unknown> {
  schema: AvroSchema;
  codec: string;
  metadata: Readonly<Record<string, Uint8Array>>;
  records: Iterable<T>;
}

export interface AvroWriteOptions {
  codec?: AvroCodec;
  level?: number;
  metadata?: Record<string, string>;
}

/** Read the header now and decode records as the iterable advances. */
export function readAvro<T>(bytes: Uint8Array, options: AvroDecodedReadOptions<T>): AvroFile<T>;
export function readAvro(
  bytes: Uint8Array, options?: AvroReadOptions & { decodeRecord?: undefined },
): AvroFile;
export function readAvro(
  bytes: Uint8Array,
  options?: AvroReadOptions & OptionalDecoder,
): AvroFile {
  const decode = options?.decodeRecord;
  checkDecoder(decode);
  const { schema, metadata, records, codec } = decodeAvro(bytes, options);
  return {
    schema, metadata, codec,
    records: decode === undefined ? records : {
      *[Symbol.iterator]() {
        let index = 0;
        for (const row of records) yield checkedRecord(decode, row, index++);
      },
    },
  };
}

export function writeAvro(
  schema: AvroSchema,
  records: Iterable<unknown>,
  { codec = 'deflate', level, metadata }: AvroWriteOptions = {},
): Uint8Array {
  return encodeAvro(schema, records, metadata, codec, level);
}

export interface AvroStreamWriteOptions extends AvroWriteOptions {
  signal?: AbortSignal;
}

/** Write one Avro container as bounded blocks from a synchronous or asynchronous source. */
export async function* writeAvroStream(
  schema: AvroSchema,
  records: AsyncIterable<unknown> | Iterable<unknown>,
  { codec = 'deflate', level, metadata = {}, signal }: AvroStreamWriteOptions = {},
): AsyncGenerator<Uint8Array, void, unknown> {
  signal?.throwIfAborted();
  const encoder = avroChunkEncoder(schema, metadata, codec, level);
  yield* encoder.stream(records, signal);
}

export interface AvroRangeSource extends Partial<AvroReadRangeSource> {
  readonly size: number;
  /** Read the exact range [start, end), supported for existing sources. */
  read(start: number, end: number, signal?: AbortSignal): Promise<Uint8Array>;
}

export interface AvroReadRangeSource {
  readonly size: number;
  /** Read `length` bytes starting at `offset`, matching Parquet's range shape. */
  readRange(offset: number, length: number, signal?: AbortSignal): Uint8Array | Promise<Uint8Array>;
}

export type RangeSource = AvroReadRangeSource;
export type AvroStreamSource = AvroRangeSource | AvroReadRangeSource;
export type AvroChunks = AsyncIterable<Uint8Array> | ReadableStream<Uint8Array>;
export type AvroInput = Uint8Array | ArrayBuffer | AvroStreamSource | AvroChunks;

function isChunkInput(input: AvroInput): input is AvroChunks {
  return Symbol.asyncIterator in input || 'getReader' in input;
}

function asStreamSource(input: Exclude<AvroInput, AvroChunks>): AvroStreamSource {
  if ('size' in input) return input;
  const bytes = input instanceof Uint8Array ? input : new Uint8Array(input);
  return {
    size: bytes.byteLength,
    readRange: (offset, length) => bytes.subarray(offset, offset + length),
  };
}

export interface AvroStreamOptions extends AvroReadOptions {
  signal?: AbortSignal;
}

async function readExactRange(
  source: AvroStreamSource,
  start: number,
  end: number,
  cancellation?: StreamCancellation,
): Promise<Buffer> {
  const signal = cancellation?.signal;
  signal?.throwIfAborted();
  let bytes: Uint8Array | undefined;
  try {
    let request: Uint8Array | Promise<Uint8Array> | undefined;
    if (typeof source.readRange === 'function') {
      request = source.readRange(start, end - start, signal);
    } else if ('read' in source && typeof source.read === 'function') {
      request = source.read(start, end, signal);
    }
    bytes = cancellation ? await cancellation.wait(request) : await request;
  } finally {
    signal?.throwIfAborted();
  }
  if (!(bytes instanceof Uint8Array)) {
    throw new IcebergError(
      'INVALID_ARGUMENT',
      'Avro range source must provide readRange(offset, length) or read(start, end)',
    );
  }
  if (bytes.byteLength !== end - start) {
    throw new IcebergError('IO_FAILURE', 'Avro source returned a short range');
  }
  return Buffer.from(bytes.buffer, bytes.byteOffset, bytes.byteLength);
}

async function readHeader(
  source: AvroStreamSource,
  maxHeaderBytes: number,
  cancellation?: StreamCancellation,
): Promise<{ header: AvroHeader; bytes: Buffer }> {
  const cap = Math.min(source.size, maxHeaderBytes);
  let end = Math.min(cap, 512);
  // Keep the header and its sync marker across reads from reusable buffers.
  let bytes = Buffer.from(await readExactRange(source, 0, end, cancellation));
  for (;;) {
    const header = readAvroHeader(bytes, false);
    if (header) return { header, bytes };
    if (end === cap) {
      if (end < source.size) {
        checkReadLimit(end + 1, maxHeaderBytes, 'Avro header size');
      }
      throw new IcebergError('CORRUPT_DATA', 'Truncated Avro header');
    }
    const next = Math.min(cap, end * 2);
    bytes = Buffer.concat([bytes, await readExactRange(source, end, next, cancellation)]);
    end = next;
  }
}

type BlockLimits = ReturnType<typeof avroBlockLimits>;

function blockReader(header: AvroHeader, limits: BlockLimits, { readerSchema, strictLogicalTypes }: ResolutionOptions) {
  const decoder = readerSchema === undefined
    ? undefined
    : avroRecordDecoder(header, readerSchema, strictLogicalTypes);
  return (payload: Buffer, size: number, count: number) => readAvroBlock(
    header,
    () => avroBlockPayload(header, payload, size, limits.decodedBytes),
    count,
    (row) => row,
    decoder,
    limits.collectionItems,
  );
}

async function* streamBlocks(
  input: AvroInput, headerLimit: number, limits: BlockLimits,
  resolution: ResolutionOptions, cancellation?: StreamCancellation,
) {
  if (isChunkInput(input)) {
    const chunks = new AvroChunkReader(input, cancellation);
    try {
      const header = await chunks.readHeader(headerLimit);
      const read = blockReader(header, limits, resolution);
      for (;;) {
        const block = await chunks.readBlock(limits);
        if (!block) return;
        yield read(block.payload, block.size, block.count);
      }
    } finally {
      await chunks.close();
    }
  }

  const source = asStreamSource(input);
  if (!Number.isSafeInteger(source.size) || source.size < 4) {
    throw new IcebergError('INVALID_ARGUMENT', 'Invalid Avro source size');
  }
  const { header, bytes } = await readHeader(source, headerLimit, cancellation);
  const read = blockReader(header, limits, resolution);
  let position = header.offset;
  let buffered = bytes.subarray(position);
  // The count and size each use at most ten bytes. Fetch the next prefix
  // with this block so remote sources usually need one request per block.
  const prefixBytes = 20;
  while (position < source.size) {
    cancellation?.signal.throwIfAborted();
    const needed = Math.min(prefixBytes, source.size - position);
    if (buffered.length < needed) {
      buffered = await readExactRange(source, position, position + needed, cancellation);
    }
    const { count, size, offset } = readAvroBlockPrefix(buffered, 0, limits);
    const start = position + offset;
    const length = size + AVRO_SYNC_BYTES;
    if (length > source.size - start) {
      throw new IcebergError('CORRUPT_DATA', 'Truncated Avro block');
    }
    position = start + length;
    buffered = buffered.subarray(offset);
    if (buffered.length < length) {
      const end = position + Math.min(prefixBytes, source.size - position);
      buffered = await readExactRange(source, start, end, cancellation);
    }
    const payload = buffered.subarray(0, length);
    buffered = buffered.subarray(length);
    yield read(payload, size, count);
  }
}

/** Read and decode one object container block at a time. */
export function streamAvro<T>(
  input: AvroInput, options: AvroStreamOptions & AvroRecordDecoder<T>,
): AsyncGenerator<Awaited<T>, void, unknown>;
export function streamAvro<T>(
  input: AvroInput, options: AvroDecodedStreamOptions<T>,
): AsyncGenerator<Awaited<T>, void, unknown>;
export function streamAvro(
  input: AvroInput, options?: AvroStreamOptions & { decodeRecord?: undefined },
): AsyncGenerator<unknown, void, unknown>;
export async function* streamAvro(
  input: AvroInput,
  options: AvroStreamOptions & OptionalDecoder = {},
): AsyncGenerator<unknown, void, unknown> {
  const { readLimits, readerSchema, strictLogicalTypes = false, signal, maxHeaderBytes, decodeRecord } = options;
  signal?.throwIfAborted();
  checkDecoder(decodeRecord);
  checkLogicalTypes(strictLogicalTypes);
  const headerLimit = avroHeaderLimit(maxHeaderBytes, 1024 * 1024);
  const limits = avroBlockLimits(readLimits);
  let index = 0;
  const resolution = readerSchema === undefined ? {} : { readerSchema, strictLogicalTypes };
  const cancellation = signal && new StreamCancellation(signal);
  try {
    for await (const block of streamBlocks(input, headerLimit, limits, resolution, cancellation)) {
      signal?.throwIfAborted();
      for (const record of block) {
        if (decodeRecord === undefined) {
          yield record;
          signal?.throwIfAborted();
          continue;
        }
        let value: unknown;
        try {
          const result = decodeRecord(record, index);
          value = cancellation ? await cancellation.wait(result) : await result;
        } catch (cause) {
          signal?.throwIfAborted();
          throw new AvroRecordError(index, cause);
        }
        signal?.throwIfAborted();
        index++;
        yield value;
        // Check before decoding another row or reporting end of input.
        signal?.throwIfAborted();
      }
    }
    signal?.throwIfAborted();
  } finally {
    cancellation?.dispose();
  }
}

export { AvroReadLimitError } from './io/read-limits.js';

export { AvroRecordError } from './record-error.js';
export { isAvroReadLimitError } from './io/read-limits.js';
