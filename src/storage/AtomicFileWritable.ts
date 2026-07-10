import fs from "node:fs";
import { mkdir, rename, rm } from "node:fs/promises";
import path from "node:path";
import { Writable, type WritableOptions } from "node:stream";

export class AtomicFileWritable extends Writable {
  private readonly tempPath: string;
  private readonly inner: fs.WriteStream;
  private finished = false;

  constructor(
    private readonly finalPath: string,
    options: WritableOptions = {}
  ) {
    super(options);
    fs.mkdirSync(path.dirname(finalPath), { recursive: true });
    this.tempPath = `${finalPath}.part-${process.pid}-${Date.now()}-${Math.random().toString(16).slice(2)}`;
    this.inner = fs.createWriteStream(this.tempPath, { flags: "wx" });
    this.inner.once("error", (error) => this.destroy(error));
  }

  get path(): string {
    return this.finalPath;
  }

  override _write(
    chunk: Buffer,
    encoding: BufferEncoding,
    callback: (error?: Error | null) => void
  ): void {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    if (!this.inner.write(buffer)) {
      this.inner.once("drain", () => callback());
      return;
    }

    callback();
  }

  override _final(callback: (error?: Error | null) => void): void {
    this.inner.end(async () => {
      try {
        await mkdir(path.dirname(this.finalPath), { recursive: true });
        await rename(this.tempPath, this.finalPath);
        this.finished = true;
        callback();
      } catch (error) {
        callback(error as Error);
      }
    });
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this.inner.destroy();
    if (this.finished) {
      callback(error);
      return;
    }

    rm(this.tempPath, { force: true }).then(() => callback(error), () => callback(error));
  }
}
