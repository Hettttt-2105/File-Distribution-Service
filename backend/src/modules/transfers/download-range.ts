export type ByteRange = { readonly start: number; readonly end: number };
export type ByteRangeResult = { readonly kind: 'full' } | { readonly kind: 'range'; readonly range: ByteRange } | { readonly kind: 'invalid' };

export function parseByteRange(header: string | undefined, sizeBytes: number): ByteRangeResult {
  if (header === undefined) return { kind: 'full' };
  if (!Number.isSafeInteger(sizeBytes) || sizeBytes < 0) return { kind: 'invalid' };
  // The architecture's documented policy is to ignore multi-range requests and send the full file.
  if (header.includes(',')) return { kind: 'full' };
  const match = /^bytes=(\d*)-(\d*)$/i.exec(header.trim());
  if (!match || sizeBytes === 0) return { kind: 'invalid' };

  const size = BigInt(sizeBytes);
  const first = match[1] ?? '';
  const second = match[2] ?? '';
  if (first === '' && second === '') return { kind: 'invalid' };

  if (first === '') {
    const suffixLength = BigInt(second);
    if (suffixLength <= 0n) return { kind: 'invalid' };
    const start = suffixLength >= size ? 0n : size - suffixLength;
    return { kind: 'range', range: { start: Number(start), end: sizeBytes - 1 } };
  }

  const start = BigInt(first);
  if (start >= size) return { kind: 'invalid' };
  const requestedEnd = second === '' ? size - 1n : BigInt(second);
  if (requestedEnd < start) return { kind: 'invalid' };
  const end = requestedEnd >= size ? size - 1n : requestedEnd;
  if (start > BigInt(Number.MAX_SAFE_INTEGER) || end > BigInt(Number.MAX_SAFE_INTEGER)) {
    return { kind: 'invalid' };
  }
  return { kind: 'range', range: { start: Number(start), end: Number(end) } };
}
