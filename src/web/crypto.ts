import { sha256 } from '@noble/hashes/sha2.js';

export function createHash(algorithm: string) {
  if (algorithm !== 'sha256') {
    throw new Error(`Unsupported digest ${algorithm}`);
  }
  const hash = sha256.create();
  return {
    update(input: Uint8Array) {
      hash.update(input);
      return this;
    },
    digest() {
      return Buffer.from(hash.digest());
    },
  };
}
