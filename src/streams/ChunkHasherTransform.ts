import { createHash, type BinaryToTextEncoding, type Hash } from "node:crypto";
import { Transform, type TransformCallback } from "node:stream";

export class ChunkHasherTransform extends Transform {
  private readonly hash: Hash;
  private readonly encoding: BinaryToTextEncoding;
  private bytes = 0;
  private chunks = 0;
  private finalDigest?: string;

  constructor(algorithm = "sha256", encoding: BinaryToTextEncoding = "hex") {
    super();
    this.hash = createHash(algorithm);
    this.encoding = encoding;
  }

  get bytesHashed(): number {
    return this.bytes;
  }

  get chunksHashed(): number {
    return this.chunks;
  }

  digest(): string {
    if (!this.finalDigest) {
      throw new Error("Digest is not available until the stream finishes");
    }

    return this.finalDigest;
  }

  override _transform(chunk: Buffer, encoding: BufferEncoding, callback: TransformCallback): void {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    this.hash.update(buffer);
    this.bytes += buffer.byteLength;
    this.chunks += 1;
    callback(null, chunk);
  }

  override _flush(callback: TransformCallback): void {
    this.finalDigest = this.hash.digest(this.encoding);
    callback();
  }
}
