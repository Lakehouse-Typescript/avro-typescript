import assert from 'node:assert/strict';
import { test } from 'node:test';
import {
  AvroReadLimitError, isAvroReadLimitError,
} from 'avro-type/errors';
import { isAvroReadLimitError as fromRoot } from 'avro-type';

test('isAvroReadLimitError matches the public class and resource', () => {
  assert.equal(fromRoot, isAvroReadLimitError);
  const error = new AvroReadLimitError('block bytes', 9, 8, 'bytes');
  assert.ok(isAvroReadLimitError(error));
  assert.ok(isAvroReadLimitError(error, 'block bytes'));
  assert.ok(isAvroReadLimitError(error, 'different', 'block bytes'));
  assert.equal(isAvroReadLimitError(error, 'different'), false);
  assert.equal(isAvroReadLimitError({ resource: 'block bytes' }), false);
  assert.equal(isAvroReadLimitError(null), false);
});
