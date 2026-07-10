import { randomUUID } from "node:crypto";
import { HttpError } from "./errors.js";

export function createUploadId(provided?: string): string {
  if (!provided) {
    return randomUUID();
  }

  const safe = provided.trim();
  if (!/^[a-zA-Z0-9._-]{1,128}$/.test(safe)) {
    throw new HttpError(400, "Upload-Id must be 1-128 chars and contain only letters, numbers, '.', '_' or '-'", "INVALID_UPLOAD_ID");
  }

  return safe;
}

export function safeFileComponent(value: string): string {
  return value.replace(/[^a-zA-Z0-9._-]/g, "_").slice(0, 160) || "unnamed";
}
