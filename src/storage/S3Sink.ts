import { PassThrough, Writable } from "node:stream";
import type { AppConfig } from "../config.js";
import type { StorageSink, StorageWriteMeta } from "./types.js";
import { safeFileComponent } from "../utils/id.js";

class S3UploadWritable extends Writable {
  private readonly passThrough = new PassThrough();
  private uploadPromise?: Promise<unknown>;

  constructor(
    private readonly config: AppConfig,
    private readonly meta: StorageWriteMeta
  ) {
    super();
  }

  override async _construct(callback: (error?: Error | null) => void): Promise<void> {
    try {
      const [{ S3Client }, { Upload }] = await Promise.all([
        import("@aws-sdk/client-s3"),
        import("@aws-sdk/lib-storage")
      ]);

      const client = new S3Client({
        region: this.config.s3Region,
        endpoint: this.config.s3Endpoint,
        forcePathStyle: this.config.s3ForcePathStyle
      });

      const extension = `${this.meta.compressed ? ".gz" : ""}${this.meta.encrypted ? ".enc" : ""}` || ".bin";
      const key = `${safeFileComponent(this.meta.uploadId)}${extension}`;
      this.uploadPromise = new Upload({
        client,
        params: {
          Bucket: this.config.s3Bucket,
          Key: key,
          Body: this.passThrough,
          ContentType: this.meta.contentType
        }
      }).done();

      callback();
    } catch (error) {
      callback(
        new Error(
          `S3 sink requires optional AWS SDK dependencies and S3_BUCKET configuration: ${
            error instanceof Error ? error.message : String(error)
          }`
        )
      );
    }
  }

  override _write(
    chunk: Buffer,
    encoding: BufferEncoding,
    callback: (error?: Error | null) => void
  ): void {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    if (!this.passThrough.write(buffer)) {
      this.passThrough.once("drain", () => callback());
      return;
    }
    callback();
  }

  override _final(callback: (error?: Error | null) => void): void {
    this.passThrough.end();
    this.uploadPromise?.then(() => callback(), callback);
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.passThrough.destroy(error ?? undefined);
    callback(error);
  }
}

export class S3Sink implements StorageSink {
  readonly name = "s3";

  constructor(private readonly config: AppConfig) {}

  createWriteStream(meta: StorageWriteMeta): Writable {
    if (!this.config.s3Bucket) {
      throw new Error("S3_BUCKET is required when sink=s3");
    }

    return new S3UploadWritable(this.config, meta);
  }
}
