import { Transform, type TransformCallback } from "node:stream";
import type { MetricsRegistry } from "../metrics/metrics.js";

export interface ChunkMetricsOptions {
  name: string;
  registry: MetricsRegistry;
  onProgress?: (bytes: number) => void;
}

export class ChunkMetricsTransform extends Transform {
  private readonly startedAt = performance.now();
  private bytes = 0;
  private chunks = 0;

  constructor(private readonly options: ChunkMetricsOptions) {
    super();
  }

  get bytesSeen(): number {
    return this.bytes;
  }

  get chunksSeen(): number {
    return this.chunks;
  }

  override _transform(chunk: Buffer, encoding: BufferEncoding, callback: TransformCallback): void {
    const byteLength = Buffer.isBuffer(chunk) ? chunk.byteLength : Buffer.byteLength(chunk, encoding);
    this.bytes += byteLength;
    this.chunks += 1;
    this.options.onProgress?.(this.bytes);
    this.publishThroughput();
    callback(null, chunk);
  }

  private publishThroughput(): void {
    const elapsedSeconds = Math.max((performance.now() - this.startedAt) / 1000, 0.001);
    this.options.registry.set(
      "byteflow_stream_throughput_bytes_per_second",
      { stream: this.options.name },
      this.bytes / elapsedSeconds
    );
  }
}
