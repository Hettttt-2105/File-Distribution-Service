import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { sha256File, sha256FileWithChunks } from '../src/services/sha256.ts';

for (const size of [0, 1, 3, 55, 56, 63, 64, 65, 1024 * 1024 + 17]) {
  const data = Buffer.alloc(size);
  for (let index = 0; index < size; index++) data[index] = (index * 31 + 7) & 0xff;
  const expected = createHash('sha256').update(data).digest('hex');
  assert.equal(await sha256File(new Blob([data])), expected, `SHA-256 matches Node for ${size} bytes`);
  const chunked = await sha256FileWithChunks(new Blob([data]), 127);
  const expectedChunks = [];
  for (let offset = 0; offset < size; offset += 127)
    expectedChunks.push(createHash('sha256').update(data.subarray(offset, Math.min(size, offset + 127))).digest('hex'));
  assert.equal(chunked.sha256, expected, `combined whole-file digest matches Node for ${size} bytes`);
  assert.deepEqual(chunked.chunkDigests, expectedChunks, `chunk digests match Node for ${size} bytes`);
}
console.log('9 SHA-256 boundary and combined chunk-digest checks passed');
