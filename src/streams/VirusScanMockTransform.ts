import { Transform, type TransformCallback } from "node:stream";
import type { MetricsRegistry } from "../metrics/metrics.js";

const defaultSignatures = ["EICAR-STANDARD-ANTIVIRUS-TEST-FILE", "MALWARE", "BYTEFLOW-BAD-SIGNATURE"];

export class VirusScanMockTransform extends Transform {
  private tail = Buffer.alloc(0);
  private readonly signatures: Buffer[];
  private readonly maxTailLength: number;

  constructor(
    signatures: string[] = defaultSignatures,
    private readonly registry?: MetricsRegistry
  ) {
    super();
    this.signatures = signatures.map((signature) => Buffer.from(signature));
    this.maxTailLength = Math.max(...this.signatures.map((signature) => signature.byteLength), 1) - 1;
  }

  override _transform(chunk: Buffer, encoding: BufferEncoding, callback: TransformCallback): void {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding);
    const scanWindow = Buffer.concat([this.tail, buffer]);

    for (const signature of this.signatures) {
      if (scanWindow.includes(signature)) {
        this.registry?.inc("byteflow_virus_scans_total", { status: "blocked" });
        callback(new Error(`Mock malware signature detected: ${signature.toString("utf8")}`));
        return;
      }
    }

    this.registry?.inc("byteflow_virus_scans_total", { status: "clean" });
    this.tail = scanWindow.subarray(Math.max(0, scanWindow.byteLength - this.maxTailLength));
    callback(null, chunk);
  }
}
