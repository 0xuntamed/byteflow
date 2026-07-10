import path from "node:path";

export interface AppConfig {
  httpHost: string;
  httpPort: number;
  tcpHost: string;
  tcpPort: number;
  dataDir: string;
  maxUploadBytes: number;
  uploadIdleTimeoutMs: number;
  uploadRateLimitBps?: number;
  tcpBatchSize: number;
  tcpBatchFlushMs: number;
  workerCount: number;
  tcpForwardHost: string;
  tcpForwardPort: number;
  s3Bucket?: string;
  s3Region: string;
  s3Endpoint?: string;
  s3ForcePathStyle: boolean;
}

const tenGiB = 10 * 1024 * 1024 * 1024;

export function loadConfig(env: NodeJS.ProcessEnv = process.env): AppConfig {
  return {
    httpHost: env.HTTP_HOST ?? "0.0.0.0",
    httpPort: numberFromEnv(env.HTTP_PORT, 8080),
    tcpHost: env.TCP_HOST ?? "0.0.0.0",
    tcpPort: numberFromEnv(env.TCP_PORT, 9000),
    dataDir: path.resolve(env.DATA_DIR ?? "data"),
    maxUploadBytes: numberFromEnv(env.MAX_UPLOAD_BYTES, tenGiB),
    uploadIdleTimeoutMs: numberFromEnv(env.UPLOAD_IDLE_TIMEOUT_MS, 30_000),
    uploadRateLimitBps: optionalNumberFromEnv(env.UPLOAD_RATE_LIMIT_BPS),
    tcpBatchSize: numberFromEnv(env.TCP_BATCH_SIZE, 100),
    tcpBatchFlushMs: numberFromEnv(env.TCP_BATCH_FLUSH_MS, 1000),
    workerCount: numberFromEnv(env.WORKER_COUNT, 2),
    tcpForwardHost: env.TCP_FORWARD_HOST ?? "127.0.0.1",
    tcpForwardPort: numberFromEnv(env.TCP_FORWARD_PORT, 9100),
    s3Bucket: env.S3_BUCKET || undefined,
    s3Region: env.S3_REGION ?? "us-east-1",
    s3Endpoint: env.S3_ENDPOINT || undefined,
    s3ForcePathStyle: (env.S3_FORCE_PATH_STYLE ?? "true").toLowerCase() === "true"
  };
}

function numberFromEnv(value: string | undefined, fallback: number): number {
  if (!value) {
    return fallback;
  }

  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed >= 0 ? parsed : fallback;
}

function optionalNumberFromEnv(value: string | undefined): number | undefined {
  if (!value) {
    return undefined;
  }

  const parsed = Number(value);
  return Number.isFinite(parsed) && parsed > 0 ? parsed : undefined;
}
