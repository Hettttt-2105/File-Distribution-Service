const K = new Uint32Array([
  0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
  0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
  0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
  0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
  0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
  0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
  0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
  0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2,
]);
const INITIAL = [0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19];
const rotate = (value: number, count: number): number => (value >>> count) | (value << (32 - count));

class Sha256 {
  private readonly state = Uint32Array.from(INITIAL);
  private readonly block = new Uint8Array(64);
  private used = 0;
  private bytes = 0n;
  private readonly words = new Uint32Array(64);

  update(input: Uint8Array): void {
    this.bytes += BigInt(input.length);
    let offset = 0;
    while (offset < input.length) {
      const count = Math.min(64 - this.used, input.length - offset);
      this.block.set(input.subarray(offset, offset + count), this.used);
      this.used += count; offset += count;
      if (this.used === 64) { this.compress(); this.used = 0; }
    }
  }

  digest(): string {
    const bitLength = this.bytes * 8n;
    this.block[this.used++] = 0x80;
    if (this.used > 56) { this.block.fill(0, this.used); this.compress(); this.used = 0; }
    this.block.fill(0, this.used, 56);
    for (let index = 0; index < 8; index++) this.block[63 - index] = Number((bitLength >> BigInt(index * 8)) & 0xffn);
    this.compress();
    return [...this.state].map((value) => value.toString(16).padStart(8, '0')).join('');
  }

  private compress(): void {
    for (let i = 0; i < 16; i++) this.words[i] = ((this.block[i * 4]! << 24) | (this.block[i * 4 + 1]! << 16) |
      (this.block[i * 4 + 2]! << 8) | this.block[i * 4 + 3]!) >>> 0;
    for (let i = 16; i < 64; i++) {
      const x = this.words[i - 15]!; const y = this.words[i - 2]!;
      const s0 = rotate(x, 7) ^ rotate(x, 18) ^ (x >>> 3);
      const s1 = rotate(y, 17) ^ rotate(y, 19) ^ (y >>> 10);
      this.words[i] = (this.words[i - 16]! + s0 + this.words[i - 7]! + s1) >>> 0;
    }
    let [a,b,c,d,e,f,g,h] = this.state as unknown as [number,number,number,number,number,number,number,number];
    for (let i = 0; i < 64; i++) {
      const s1 = rotate(e, 6) ^ rotate(e, 11) ^ rotate(e, 25);
      const choice = (e & f) ^ (~e & g);
      const t1 = (h + s1 + choice + K[i]! + this.words[i]!) >>> 0;
      const s0 = rotate(a, 2) ^ rotate(a, 13) ^ rotate(a, 22);
      const majority = (a & b) ^ (a & c) ^ (b & c);
      const t2 = (s0 + majority) >>> 0;
      h=g; g=f; f=e; e=(d+t1)>>>0; d=c; c=b; b=a; a=(t1+t2)>>>0;
    }
    const result = [a,b,c,d,e,f,g,h];
    for (let i = 0; i < 8; i++) this.state[i] = (this.state[i]! + result[i]!) >>> 0;
  }
}

async function sha256Bytes(bytes: Uint8Array): Promise<string> {
  if (globalThis.crypto?.subtle) {
    const input = bytes.slice();
    const digest = new Uint8Array(await globalThis.crypto.subtle.digest('SHA-256', input));
    return [...digest].map((value) => value.toString(16).padStart(2, '0')).join('');
  }
  const hash = new Sha256();
  hash.update(bytes);
  return hash.digest();
}

export async function sha256File(file: Blob, onProgress?: (bytes: number) => void, signal?: AbortSignal): Promise<string> {
  const hash = new Sha256();
  const sliceBytes = 1024 * 1024;
  for (let offset = 0; offset < file.size; offset += sliceBytes) {
    if (signal?.aborted) throw new DOMException('Upload cancelled', 'AbortError');
    const bytes = new Uint8Array(await file.slice(offset, Math.min(file.size, offset + sliceBytes)).arrayBuffer());
    hash.update(bytes); onProgress?.(Math.min(file.size, offset + bytes.length));
  }
  return hash.digest();
}

export async function sha256FileWithChunks(file: Blob, chunkBytes = 512 * 1024,
  onProgress?: (bytes: number) => void, signal?: AbortSignal): Promise<{ sha256: string; chunkDigests: string[] }> {
  if (!Number.isSafeInteger(chunkBytes) || chunkBytes <= 0) throw new RangeError('chunkBytes must be a positive safe integer');
  const hash = new Sha256();
  const chunkDigests: string[] = [];
  for (let offset = 0; offset < file.size; offset += chunkBytes) {
    if (signal?.aborted) throw new DOMException('Upload cancelled', 'AbortError');
    const bytes = new Uint8Array(await file.slice(offset, Math.min(file.size, offset + chunkBytes)).arrayBuffer());
    hash.update(bytes);
    chunkDigests.push(await sha256Bytes(bytes));
    onProgress?.(Math.min(file.size, offset + bytes.length));
  }
  return { sha256: hash.digest(), chunkDigests };
}

export async function sha256Blob(blob: Blob): Promise<string> {
  return sha256Bytes(new Uint8Array(await blob.arrayBuffer()));
}
