import { createCipheriv, createHash, randomBytes, type Cipher } from "node:crypto";
import { Transform, type TransformCallback } from "node:stream";

export class EncryptionTransform extends Transform {
  private readonly cipher: Cipher;
  readonly iv: Buffer;

  constructor(secret: string, iv = randomBytes(16)) {
    super();
    this.iv = iv;
    const key = createHash("sha256").update(secret).digest();
    this.cipher = createCipheriv("aes-256-ctr", key, iv);
  }

  override _transform(chunk: Buffer, encoding: BufferEncoding, callback: TransformCallback): void {
    try {
      const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
      callback(null, this.cipher.update(buffer));
    } catch (error) {
      callback(error as Error);
    }
  }

  override _flush(callback: TransformCallback): void {
    try {
      const final = this.cipher.final();
      if (final.byteLength > 0) {
        this.push(final);
      }
      callback();
    } catch (error) {
      callback(error as Error);
    }
  }
}
