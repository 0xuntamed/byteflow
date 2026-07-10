import { Transform, type TransformCallback } from "node:stream";
import type { MetricsRegistry } from "../metrics/metrics.js";

export class JsonValidatorTransform extends Transform {
  constructor(private readonly registry?: MetricsRegistry) {
    super({ readableObjectMode: true, writableObjectMode: true });
  }

  override _transform(line: string, _encoding: BufferEncoding, callback: TransformCallback): void {
    try {
      const parsed = JSON.parse(line) as unknown;
      if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
        this.registry?.inc("byteflow_tcp_lines_total", { status: "invalid" });
        callback();
        return;
      }

      this.registry?.inc("byteflow_tcp_lines_total", { status: "valid" });
      callback(null, parsed);
    } catch {
      this.registry?.inc("byteflow_tcp_lines_total", { status: "invalid" });
      callback();
    }
  }
}
