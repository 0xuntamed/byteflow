import fs from "node:fs";
import { mkdir } from "node:fs/promises";
import path from "node:path";
import { once } from "node:events";
import { Writable, type WritableOptions } from "node:stream";
import type { MetricsRegistry } from "../metrics/metrics.js";

export interface BatchWriterOptions {
  filePath: string;
  batchSize: number;
  flushMs: number;
  registry?: MetricsRegistry;
}

export class BatchWriterTransform extends Writable {
  private readonly destination: fs.WriteStream;
  private readonly timer: NodeJS.Timeout;
  private readonly batch: unknown[] = [];
  private flushChain = Promise.resolve();

  constructor(private readonly options: BatchWriterOptions, writableOptions: WritableOptions = {}) {
    super({ ...writableOptions, objectMode: true });
    fs.mkdirSync(path.dirname(options.filePath), { recursive: true });
    this.destination = fs.createWriteStream(options.filePath, { flags: "a" });
    this.timer = setInterval(() => {
      this.flushNow().catch((error) => this.destroy(error));
    }, options.flushMs);
    this.timer.unref();
  }

  override _write(record: unknown, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    this.batch.push(record);
    if (this.batch.length < this.options.batchSize) {
      callback();
      return;
    }

    this.flushNow().then(() => callback(), callback);
  }

  override _final(callback: (error?: Error | null) => void): void {
    clearInterval(this.timer);
    this.flushNow()
      .then(() => new Promise<void>((resolve, reject) => {
        this.destination.end((error?: Error | null) => (error ? reject(error) : resolve()));
      }))
      .then(() => callback(), callback);
  }

  override _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    clearInterval(this.timer);
    this.destination.destroy();
    callback(error);
  }

  private flushNow(): Promise<void> {
    const records = this.batch.splice(0);
    if (records.length === 0) {
      return this.flushChain;
    }

    this.flushChain = this.flushChain.then(async () => {
      await mkdir(path.dirname(this.options.filePath), { recursive: true });
      const payload = `${records.map((record) => JSON.stringify(record)).join("\n")}\n`;
      if (!this.destination.write(payload)) {
        await once(this.destination, "drain");
      }
      this.options.registry?.inc("byteflow_tcp_batches_total", {}, 1);
    });

    return this.flushChain;
  }
}
