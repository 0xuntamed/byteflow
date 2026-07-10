export interface ContentRange {
  start: number;
  end: number;
  total: number;
}

export interface UploadResult {
  uploadId: string;
  status: "partial" | "complete";
  bytesReceived: number;
  sha256?: string;
  sink: string;
  durationMs: number;
  receivedRanges?: Array<[number, number]>;
  nextOffset?: number;
}

export type WorkerJobType =
  | "compressionBenchmark"
  | "checksumValidation"
  | "malwareSignatureScan"
  | "metadataExtraction";

export interface WorkerJob {
  id: string;
  type: WorkerJobType;
  payload: unknown;
}

export interface WorkerJobResult {
  id: string;
  type: WorkerJobType;
  ok: boolean;
  result?: unknown;
  error?: string;
}
