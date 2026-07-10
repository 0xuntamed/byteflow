import fs from "node:fs";
import { mkdir, readFile, rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { AtomicFileWritable } from "../storage/AtomicFileWritable.js";
import type { ContentRange } from "../types.js";
import { HttpError } from "../utils/errors.js";
import { safeFileComponent } from "../utils/id.js";
import { coalesceRanges, nextMissingOffset, uploadIsComplete } from "../utils/ranges.js";

export interface UploadChunkRecord {
  start: number;
  end: number;
  bytes: number;
  sha256: string;
  fileName: string;
  receivedAt: string;
}

export interface UploadManifest {
  uploadId: string;
  totalBytes: number;
  status: "partial" | "complete";
  chunks: UploadChunkRecord[];
  createdAt: string;
  updatedAt: string;
  completedAt?: string;
}

export interface UploadStatus {
  uploadId: string;
  status: "missing" | "partial" | "complete";
  totalBytes?: number;
  receivedRanges: Array<[number, number]>;
  nextOffset: number;
}

export class ResumableUploadStore {
  constructor(private readonly rootDir: string) {}

  async getManifest(uploadId: string): Promise<UploadManifest | undefined> {
    try {
      const raw = await readFile(this.manifestPath(uploadId), "utf8");
      return JSON.parse(raw) as UploadManifest;
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") {
        return undefined;
      }
      throw error;
    }
  }

  async getStatus(uploadId: string): Promise<UploadStatus> {
    const manifest = await this.getManifest(uploadId);
    if (!manifest) {
      return {
        uploadId,
        status: "missing",
        receivedRanges: [],
        nextOffset: 0
      };
    }

    const receivedRanges = this.receivedRanges(manifest);
    return {
      uploadId,
      status: manifest.status,
      totalBytes: manifest.totalBytes,
      receivedRanges,
      nextOffset: nextMissingOffset(receivedRanges)
    };
  }

  async prepareChunk(uploadId: string, range: ContentRange): Promise<AtomicFileWritable> {
    const manifest = await this.getOrCreateManifest(uploadId, range.total);

    if (manifest.status === "complete") {
      throw new HttpError(409, "Upload is already complete", "UPLOAD_ALREADY_COMPLETE");
    }

    this.assertRangeCompatible(manifest, range);
    await mkdir(this.uploadDir(uploadId), { recursive: true });
    return new AtomicFileWritable(this.chunkPath(uploadId, range));
  }

  async recordChunk(uploadId: string, range: ContentRange, bytes: number, sha256: string): Promise<UploadManifest> {
    if (bytes !== range.end - range.start + 1) {
      throw new HttpError(400, `Range expected ${range.end - range.start + 1} bytes but received ${bytes}`, "RANGE_SIZE_MISMATCH");
    }

    const manifest = await this.getOrCreateManifest(uploadId, range.total);
    this.assertRangeCompatible(manifest, range);

    const fileName = this.chunkFileName(range);
    manifest.chunks = manifest.chunks.filter((chunk) => !(chunk.start === range.start && chunk.end === range.end));
    manifest.chunks.push({
      start: range.start,
      end: range.end,
      bytes,
      sha256,
      fileName,
      receivedAt: new Date().toISOString()
    });

    const receivedRanges = this.receivedRanges(manifest);
    manifest.status = uploadIsComplete(receivedRanges, manifest.totalBytes) ? "complete" : "partial";
    manifest.updatedAt = new Date().toISOString();
    if (manifest.status === "complete") {
      manifest.completedAt = manifest.updatedAt;
    }

    await this.saveManifest(manifest);
    return manifest;
  }

  async markComplete(uploadId: string): Promise<void> {
    const manifest = await this.getManifest(uploadId);
    if (!manifest) {
      return;
    }

    manifest.status = "complete";
    manifest.completedAt = new Date().toISOString();
    manifest.updatedAt = manifest.completedAt;
    await this.saveManifest(manifest);
  }

  async deleteUpload(uploadId: string): Promise<void> {
    await rm(this.uploadDir(uploadId), { recursive: true, force: true });
  }

  async *readChunks(uploadId: string): AsyncGenerator<Buffer> {
    const manifest = await this.getManifest(uploadId);
    if (!manifest || manifest.status !== "complete") {
      throw new HttpError(409, "Upload chunks are not complete", "UPLOAD_NOT_COMPLETE");
    }

    const chunks = [...manifest.chunks].sort((left, right) => left.start - right.start);
    const ranges = this.receivedRanges(manifest);
    if (!uploadIsComplete(ranges, manifest.totalBytes)) {
      throw new HttpError(409, "Upload manifest has gaps", "UPLOAD_HAS_GAPS");
    }

    for (const chunk of chunks) {
      const stream = fs.createReadStream(path.join(this.uploadDir(uploadId), chunk.fileName));
      for await (const data of stream) {
        yield Buffer.isBuffer(data) ? data : Buffer.from(data);
      }
    }
  }

  receivedRanges(manifest: UploadManifest): Array<[number, number]> {
    return coalesceRanges(manifest.chunks.map((chunk) => [chunk.start, chunk.end]));
  }

  private async getOrCreateManifest(uploadId: string, totalBytes: number): Promise<UploadManifest> {
    const existing = await this.getManifest(uploadId);
    if (existing) {
      if (existing.totalBytes !== totalBytes) {
        throw new HttpError(409, "Upload total size does not match existing manifest", "UPLOAD_TOTAL_MISMATCH");
      }
      return existing;
    }

    const now = new Date().toISOString();
    const manifest: UploadManifest = {
      uploadId,
      totalBytes,
      status: "partial",
      chunks: [],
      createdAt: now,
      updatedAt: now
    };
    await this.saveManifest(manifest);
    return manifest;
  }

  private assertRangeCompatible(manifest: UploadManifest, range: ContentRange): void {
    for (const chunk of manifest.chunks) {
      const exactRetry = chunk.start === range.start && chunk.end === range.end;
      const overlaps = range.start <= chunk.end && chunk.start <= range.end;
      if (overlaps && !exactRetry) {
        throw new HttpError(409, "Content-Range overlaps an existing chunk", "RANGE_OVERLAP");
      }
    }
  }

  private async saveManifest(manifest: UploadManifest): Promise<void> {
    await mkdir(this.uploadDir(manifest.uploadId), { recursive: true });
    await writeFile(this.manifestPath(manifest.uploadId), `${JSON.stringify(manifest, null, 2)}\n`);
  }

  private uploadDir(uploadId: string): string {
    return path.join(this.rootDir, "uploads", safeFileComponent(uploadId));
  }

  private manifestPath(uploadId: string): string {
    return path.join(this.uploadDir(uploadId), "manifest.json");
  }

  private chunkPath(uploadId: string, range: ContentRange): string {
    return path.join(this.uploadDir(uploadId), this.chunkFileName(range));
  }

  private chunkFileName(range: ContentRange): string {
    return `chunk-${range.start}-${range.end}.bin`;
  }
}
