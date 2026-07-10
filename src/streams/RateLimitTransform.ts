import { Transform, type TransformCallback } from "node:stream";

export class RateLimitTransform extends Transform {
  private bytes = 0;
  private readonly startedAt = performance.now();

  constructor(private readonly bytesPerSecond?: number) {
    super();
  }

  override _transform(chunk: Buffer, encoding: BufferEncoding, callback: TransformCallback): void {
    if (!this.bytesPerSecond || this.bytesPerSecond <= 0) {
      callback(null, chunk);
      return;
    }

    const byteLength = Buffer.isBuffer(chunk) ? chunk.byteLength : Buffer.byteLength(chunk, encoding);
    this.bytes += byteLength;

    const expectedElapsedMs = (this.bytes / this.bytesPerSecond) * 1000;
    const actualElapsedMs = performance.now() - this.startedAt;
    const delayMs = Math.max(0, expectedElapsedMs - actualElapsedMs);

    if (delayMs === 0) {
      callback(null, chunk);
      return;
    }

    setTimeout(() => callback(null, chunk), delayMs);
  }
}
