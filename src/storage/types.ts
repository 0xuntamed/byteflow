import type { Writable } from "node:stream";
import type { ContentRange } from "../types.js";

export interface StorageWriteMeta {
  uploadId: string;
  originalName?: string;
  contentType?: string;
  totalBytes?: number;
  contentRange?: ContentRange;
  compressed?: boolean;
  encrypted?: boolean;
  encryptionIv?: string;
}

export interface StorageSink {
  readonly name: string;
  createWriteStream(meta: StorageWriteMeta): Writable;
}

export type StorageSinkName = "local" | "null" | "tcp" | "s3";
