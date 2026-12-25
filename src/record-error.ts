export class AvroRecordError extends Error {
  constructor(readonly index: number, cause: unknown) {
    super(`Invalid Avro record at index ${index}`, { cause });
    this.name = 'AvroRecordError';
  }
}
