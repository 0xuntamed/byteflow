import { Transform, type TransformCallback } from "node:stream";
import { HttpError } from "../utils/errors.js";

export interface MaxBytesOptions {
  maxBytes: number;
  expectedBytes?: number;
}

export class MaxBytesTransform extends Transform {
  private bytes = 0;

  constructor(private readonly options: MaxBytesOptions) {
    super();
  }

  get bytesSeen(): number {
    return this.bytes;
  }

  override _transform(chunk: Buffer, encoding: BufferEncoding, callback: TransformCallback): void {
    const byteLength = Buffer.isBuffer(chunk) ? chunk.byteLength : Buffer.byteLength(chunk, encoding);
    this.bytes += byteLength;

    if (this.bytes > this.options.maxBytes) {
      callback(new HttpError(413, `Upload exceeded maximum size of ${this.options.maxBytes} bytes`, "UPLOAD_TOO_LARGE"));
      return;
    }

    callback(null, chunk);
  }

  override _flush(callback: TransformCallback): void {
    if (this.options.expectedBytes !== undefined && this.bytes !== this.options.expectedBytes) {
      callback(
        new HttpError(
          400,
          `Expected ${this.options.expectedBytes} bytes but received ${this.bytes}`,
          "UPLOAD_SIZE_MISMATCH"
        )
      );
      return;
    }

    callback();
  }
}
