import type { IncomingMessage, ServerResponse } from "node:http";
import { Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import { createGzip } from "node:zlib";
import type { AppConfig } from "../config.js";
import type { MetricsRegistry } from "../metrics/metrics.js";
import { observeStream } from "../metrics/metrics.js";
import type { ResumableUploadStore, UploadManifest } from "../resumable/index.js";
import {
  ChunkHasherTransform,
  ChunkMetricsTransform,
  EncryptionTransform,
  MaxBytesTransform,
  RateLimitTransform,
  VirusScanMockTransform
} from "../streams/index.js";
import { createStorageSink } from "../storage/index.js";
import type { StorageSink, StorageWriteMeta } from "../storage/index.js";
import type { ContentRange, UploadResult } from "../types.js";
import { HttpError, statusCodeForError } from "../utils/errors.js";
import { headerValue, sendJson } from "../utils/http.js";
import { createUploadId } from "../utils/id.js";
import { parseContentRange, rangeLength, nextMissingOffset } from "../utils/ranges.js";

export class UploadHandler {
  constructor(
    private readonly config: AppConfig,
    private readonly registry: MetricsRegistry,
    private readonly resumableStore: ResumableUploadStore
  ) {}

  async handle(request: IncomingMessage, response: ServerResponse, url: URL): Promise<void> {
    const startedAt = performance.now();
    const sinkName = url.searchParams.get("sink") ?? "local";
    const sink = createStorageSink(sinkName, this.config);
    const providedUploadId = headerValue(request.headers["upload-id"]);
    const uploadId = createUploadId(providedUploadId);
    const contentRange = parseContentRange(headerValue(request.headers["content-range"]));
    const contentLength = parseContentLength(headerValue(request.headers["content-length"]));
    const encryptionKey = headerValue(request.headers["x-encrypt-key"]);
    const contentType = headerValue(request.headers["content-type"]);

    if (contentRange && contentLength !== undefined && contentLength !== rangeLength(contentRange)) {
      throw new HttpError(400, "Content-Length must match Content-Range length", "CONTENT_LENGTH_RANGE_MISMATCH");
    }

    if ((contentRange?.total ?? contentLength ?? 0) > this.config.maxUploadBytes) {
      throw new HttpError(413, `Upload exceeds maximum size of ${this.config.maxUploadBytes} bytes`, "UPLOAD_TOO_LARGE");
    }

    this.registry.inc("byteflow_active_uploads", {}, 1);

    try {
      const result = contentRange
        ? await this.handleResumableUpload({
            request,
            uploadId,
            sink,
            contentRange,
            contentLength,
            encryptionKey,
            contentType,
            startedAt
          })
        : await this.handleStreamingUpload({
            request,
            uploadId,
            sink,
            contentLength,
            encryptionKey,
            contentType,
            startedAt
          });

      this.registry.inc("byteflow_uploads_total", { status: result.status, sink: sink.name });
      this.registry.inc("byteflow_upload_bytes_total", { sink: sink.name }, result.bytesReceived);
      this.registry.observe("byteflow_upload_duration_seconds", { sink: sink.name }, result.durationMs / 1000);
      sendJson(response, result.status === "partial" ? 202 : 200, result);
    } catch (error) {
      this.registry.inc("byteflow_uploads_total", { status: `failed_${statusCodeForError(error)}`, sink: sink.name });
      throw error;
    } finally {
      request.socket.setTimeout(0);
      this.registry.inc("byteflow_active_uploads", {}, -1);
    }
  }

  private async handleStreamingUpload(input: {
    request: IncomingMessage;
    uploadId: string;
    sink: StorageSink;
    contentLength?: number;
    encryptionKey?: string;
    contentType?: string;
    startedAt: number;
  }): Promise<UploadResult> {
    const hasher = new ChunkHasherTransform();
    const metrics = new ChunkMetricsTransform({
      name: `upload-${input.uploadId}`,
      registry: this.registry
    });
    const maxBytes = new MaxBytesTransform({
      maxBytes: this.config.maxUploadBytes,
      expectedBytes: input.contentLength
    });
    const gzip = createGzip();
    const encryption = input.encryptionKey ? new EncryptionTransform(input.encryptionKey) : undefined;
    const storageMeta = this.createStorageMeta(input.uploadId, input.contentType, input.contentLength, encryption);
    const destination = input.sink.createWriteStream(storageMeta);

    await this.runUploadPipeline(
      input.request,
      [
        new RateLimitTransform(this.config.uploadRateLimitBps),
        maxBytes,
        new VirusScanMockTransform(undefined, this.registry),
        metrics,
        hasher,
        gzip,
        ...(encryption ? [encryption] : []),
        destination
      ],
      `upload-${input.uploadId}`
    );

    return {
      uploadId: input.uploadId,
      status: "complete",
      bytesReceived: metrics.bytesSeen,
      sha256: hasher.digest(),
      sink: input.sink.name,
      durationMs: Math.round(performance.now() - input.startedAt)
    };
  }

  private async handleResumableUpload(input: {
    request: IncomingMessage;
    uploadId: string;
    sink: StorageSink;
    contentRange: ContentRange;
    contentLength?: number;
    encryptionKey?: string;
    contentType?: string;
    startedAt: number;
  }): Promise<UploadResult> {
    const expectedBytes = rangeLength(input.contentRange);
    const hasher = new ChunkHasherTransform();
    const metrics = new ChunkMetricsTransform({
      name: `upload-${input.uploadId}-chunk`,
      registry: this.registry
    });
    const chunkDestination = await this.resumableStore.prepareChunk(input.uploadId, input.contentRange);

    await this.runUploadPipeline(
      input.request,
      [
        new RateLimitTransform(this.config.uploadRateLimitBps),
        new MaxBytesTransform({ maxBytes: expectedBytes, expectedBytes }),
        new VirusScanMockTransform(undefined, this.registry),
        metrics,
        hasher,
        chunkDestination
      ],
      `upload-${input.uploadId}-chunk`
    );

    const manifest = await this.resumableStore.recordChunk(
      input.uploadId,
      input.contentRange,
      metrics.bytesSeen,
      hasher.digest()
    );

    const receivedRanges = this.resumableStore.receivedRanges(manifest);
    this.registry.inc("byteflow_resumable_uploads_total", { status: manifest.status });

    if (manifest.status === "partial") {
      return {
        uploadId: input.uploadId,
        status: "partial",
        bytesReceived: metrics.bytesSeen,
        sink: input.sink.name,
        durationMs: Math.round(performance.now() - input.startedAt),
        receivedRanges,
        nextOffset: nextMissingOffset(receivedRanges)
      };
    }

    const finalDigest = await this.mergeCompleteUpload({
      uploadId: input.uploadId,
      manifest,
      sink: input.sink,
      encryptionKey: input.encryptionKey,
      contentType: input.contentType,
      request: input.request
    });

    return {
      uploadId: input.uploadId,
      status: "complete",
      bytesReceived: manifest.totalBytes,
      sha256: finalDigest,
      sink: input.sink.name,
      durationMs: Math.round(performance.now() - input.startedAt),
      receivedRanges,
      nextOffset: manifest.totalBytes
    };
  }

  private async mergeCompleteUpload(input: {
    uploadId: string;
    manifest: UploadManifest;
    sink: StorageSink;
    encryptionKey?: string;
    contentType?: string;
    request: IncomingMessage;
  }): Promise<string> {
    const finalHasher = new ChunkHasherTransform();
    const gzip = createGzip();
    const encryption = input.encryptionKey ? new EncryptionTransform(input.encryptionKey) : undefined;
    const storageMeta = this.createStorageMeta(
      input.uploadId,
      input.contentType,
      input.manifest.totalBytes,
      encryption
    );
    const destination = input.sink.createWriteStream(storageMeta);
    const source = Readable.from(this.resumableStore.readChunks(input.uploadId));

    await this.runUploadPipeline(
      input.request,
      [source, finalHasher, gzip, ...(encryption ? [encryption] : []), destination],
      `upload-${input.uploadId}-merge`,
      false
    );

    await this.resumableStore.markComplete(input.uploadId);
    return finalHasher.digest();
  }

  private async runUploadPipeline(
    request: IncomingMessage,
    stages: Array<NodeJS.ReadableStream | NodeJS.WritableStream>,
    streamName: string,
    includeRequest = true
  ): Promise<void> {
    const controller = new AbortController();
    let abortReason: Error | undefined;
    const cleanupObservers: Array<() => void> = [];
    const onAborted = () => {
      abortReason = new HttpError(499, "Client disconnected before upload completed", "CLIENT_DISCONNECTED");
      controller.abort(abortReason);
    };
    const onTimeout = () => {
      abortReason = new HttpError(408, "Upload timed out while waiting for data", "UPLOAD_TIMEOUT");
      controller.abort(abortReason);
      request.destroy(abortReason);
    };

    if (includeRequest) {
      request.once("aborted", onAborted);
      request.socket.setTimeout(this.config.uploadIdleTimeoutMs, onTimeout);
    }

    try {
      if (includeRequest) {
        cleanupObservers.push(observeStream(this.registry, request, `${streamName}-request`));
      }

      stages.forEach((stage, index) => {
        cleanupObservers.push(observeStream(this.registry, stage as Writable & Readable, `${streamName}-${index}`));
      });

      const pipelineStages = includeRequest ? [request, ...stages] : stages;
      await pipeline(pipelineStages, { signal: controller.signal });
    } catch (error) {
      if (abortReason) {
        throw abortReason;
      }
      throw error;
    } finally {
      if (includeRequest) {
        request.off("aborted", onAborted);
        request.socket.off("timeout", onTimeout);
      }
      cleanupObservers.forEach((cleanup) => cleanup());
    }
  }

  private createStorageMeta(
    uploadId: string,
    contentType: string | undefined,
    totalBytes: number | undefined,
    encryption: EncryptionTransform | undefined
  ): StorageWriteMeta {
    return {
      uploadId,
      contentType,
      totalBytes,
      compressed: true,
      encrypted: Boolean(encryption),
      encryptionIv: encryption?.iv.toString("hex")
    };
  }
}

function parseContentLength(value: string | undefined): number | undefined {
  if (!value) {
    return undefined;
  }

  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new HttpError(400, "Content-Length must be a non-negative safe integer", "INVALID_CONTENT_LENGTH");
  }

  return parsed;
}
