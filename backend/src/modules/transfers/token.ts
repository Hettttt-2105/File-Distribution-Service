import { createHash, randomBytes, timingSafeEqual } from 'node:crypto';

export const OPAQUE_TOKEN_PATTERN = /^[A-Za-z0-9_-]{43}$/;
const ZERO_HASH = '0'.repeat(64);

export function generateOpaqueToken(): string {
  return randomBytes(32).toString('base64url');
}

export function isOpaqueToken(value: string): boolean {
  return OPAQUE_TOKEN_PATTERN.test(value) && Buffer.from(value, 'base64url').toString('base64url') === value;
}

export function hashOpaqueToken(token: string): string {
  return createHash('sha256').update(token, 'utf8').digest('hex');
}

export function verifyOpaqueTokenHash(storedHash: string | null, token: string): boolean {
  const candidateHash = hashOpaqueToken(token);
  const storedIsValid = storedHash !== null && /^[a-f0-9]{64}$/.test(storedHash);
  const expected = Buffer.from(storedIsValid ? storedHash : ZERO_HASH, 'hex');
  const candidate = Buffer.from(candidateHash, 'hex');
  const matches = timingSafeEqual(expected, candidate);
  return storedIsValid && matches;
}
