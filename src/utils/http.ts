import type { IncomingMessage, ServerResponse } from "node:http";
import { HttpError } from "./errors.js";

export function sendJson(
  response: ServerResponse,
  statusCode: number,
  body: unknown,
  extraHeaders: Record<string, string> = {}
): void {
  if (response.headersSent || response.writableEnded) {
    return;
  }

  const payload = Buffer.from(`${JSON.stringify(body)}\n`);
  response.writeHead(statusCode, {
    "content-type": "application/json; charset=utf-8",
    "content-length": String(payload.byteLength),
    ...extraHeaders
  });
  response.end(payload);
}

export function sendText(
  response: ServerResponse,
  statusCode: number,
  body: string,
  contentType = "text/plain; charset=utf-8"
): void {
  if (response.headersSent || response.writableEnded) {
    return;
  }

  const payload = Buffer.from(body);
  response.writeHead(statusCode, {
    "content-type": contentType,
    "content-length": String(payload.byteLength)
  });
  response.end(payload);
}

export async function readJsonBody<T>(
  request: IncomingMessage,
  maxBytes = 1024 * 1024
): Promise<T> {
  const chunks: Buffer[] = [];
  let total = 0;

  for await (const chunk of request) {
    const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buffer.byteLength;
    if (total > maxBytes) {
      throw new HttpError(413, "JSON body too large", "JSON_TOO_LARGE");
    }
    chunks.push(buffer);
  }

  if (chunks.length === 0) {
    return {} as T;
  }

  try {
    return JSON.parse(Buffer.concat(chunks).toString("utf8")) as T;
  } catch {
    throw new HttpError(400, "Invalid JSON body", "INVALID_JSON");
  }
}

export function headerValue(value: string | string[] | undefined): string | undefined {
  if (Array.isArray(value)) {
    return value[0];
  }

  return value;
}
