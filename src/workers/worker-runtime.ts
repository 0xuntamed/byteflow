import { createHash } from "node:crypto";
import { parentPort } from "node:worker_threads";
import { gzipSync } from "node:zlib";
import type { WorkerJob, WorkerJobResult } from "../types.js";

if (!parentPort) {
  throw new Error("worker-runtime must be started as a worker thread");
}

parentPort.on("message", (job: WorkerJob) => {
  const startedAt = performance.now();
  try {
    const result = runJob(job);
    parentPort?.postMessage({
      id: job.id,
      type: job.type,
      ok: true,
      result: {
        ...result,
        durationMs: Math.round(performance.now() - startedAt)
      }
    } satisfies WorkerJobResult);
  } catch (error) {
    parentPort?.postMessage({
      id: job.id,
      type: job.type,
      ok: false,
      error: error instanceof Error ? error.message : String(error)
    } satisfies WorkerJobResult);
  }
});

function runJob(job: WorkerJob): Record<string, unknown> {
  switch (job.type) {
    case "compressionBenchmark":
      return compressionBenchmark(asRecord(job.payload));
    case "checksumValidation":
      return checksumValidation(asRecord(job.payload));
    case "malwareSignatureScan":
      return malwareSignatureScan(asRecord(job.payload));
    case "metadataExtraction":
      return metadataExtraction(asRecord(job.payload));
  }
}

function compressionBenchmark(payload: Record<string, unknown>): Record<string, unknown> {
  const bytes = boundedNumber(payload.bytes, 1024 * 1024, 1, 64 * 1024 * 1024);
  const iterations = boundedNumber(payload.iterations, 3, 1, 100);
  const input = Buffer.alloc(bytes, "byteflow-worker-benchmark");
  let compressedBytes = 0;

  for (let index = 0; index < iterations; index += 1) {
    compressedBytes += gzipSync(input).byteLength;
  }

  return {
    bytes,
    iterations,
    compressedBytes,
    ratio: compressedBytes / (bytes * iterations)
  };
}

function checksumValidation(payload: Record<string, unknown>): Record<string, unknown> {
  const data = payload.data === undefined ? "" : String(payload.data);
  const encoding = payload.encoding === "base64" ? "base64" : "utf8";
  const expectedSha256 = payload.expectedSha256 === undefined ? undefined : String(payload.expectedSha256);
  const sha256 = createHash("sha256").update(Buffer.from(data, encoding)).digest("hex");

  return {
    sha256,
    matches: expectedSha256 ? sha256 === expectedSha256 : undefined
  };
}

function malwareSignatureScan(payload: Record<string, unknown>): Record<string, unknown> {
  const data = payload.data === undefined ? "" : String(payload.data);
  const signatures = Array.isArray(payload.signatures)
    ? payload.signatures.map((signature) => String(signature))
    : ["EICAR-STANDARD-ANTIVIRUS-TEST-FILE", "MALWARE", "BYTEFLOW-BAD-SIGNATURE"];
  const matched = signatures.find((signature) => data.includes(signature));

  return {
    clean: !matched,
    matchedSignature: matched
  };
}

function metadataExtraction(payload: Record<string, unknown>): Record<string, unknown> {
  const data = Buffer.from(payload.data === undefined ? "" : String(payload.data), payload.encoding === "base64" ? "base64" : "utf8");
  const type = detectType(data);

  return {
    bytes: data.byteLength,
    type
  };
}

function detectType(data: Buffer): string {
  if (data.subarray(0, 8).equals(Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]))) {
    return "image/png";
  }
  if (data.subarray(0, 3).equals(Buffer.from([0xff, 0xd8, 0xff]))) {
    return "image/jpeg";
  }
  if (data.subarray(4, 8).toString("ascii") === "ftyp") {
    return "video/mp4";
  }
  return "application/octet-stream";
}

function boundedNumber(value: unknown, fallback: number, min: number, max: number): number {
  const parsed = typeof value === "number" ? value : Number(value);
  if (!Number.isFinite(parsed)) {
    return fallback;
  }

  return Math.min(max, Math.max(min, Math.floor(parsed)));
}

function asRecord(payload: unknown): Record<string, unknown> {
  return payload && typeof payload === "object" && !Array.isArray(payload) ? (payload as Record<string, unknown>) : {};
}
