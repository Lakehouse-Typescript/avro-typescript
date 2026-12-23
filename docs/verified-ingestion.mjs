import { createHash } from 'node:crypto';
import { readAvro } from 'avro-type';

// Obtain the manifest independently from the producer's completed upload.
export function verifyAvroUpload(bytes, generation, manifest) {
  if (generation !== manifest.generation) throw new Error('Unexpected object generation');
  if (BigInt(bytes.byteLength) !== manifest.expectedBytes) throw new Error('Unexpected byte count');
  const checksum = createHash('sha256').update(bytes).digest('hex');
  if (checksum !== manifest.sha256) throw new Error('Unexpected SHA-256 digest');

  // The repeatable iterable lets us validate every block before handing off rows.
  const file = readAvro(bytes);
  let rows = 0n;
  for (const record of file.records) {
    void record;
    rows++;
  }
  if (rows !== manifest.expectedRows) throw new Error('Unexpected row count');
  return file.records;
}
