import type { ContentRange } from "../types.js";
import { HttpError } from "./errors.js";

export function parseContentRange(value: string | undefined): ContentRange | undefined {
  if (!value) {
    return undefined;
  }

  const match = /^bytes\s+(\d+)-(\d+)\/(\d+)$/i.exec(value.trim());
  if (!match) {
    throw new HttpError(400, "Content-Range must look like 'bytes start-end/total'", "INVALID_CONTENT_RANGE");
  }

  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = Number(match[3]);

  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || !Number.isSafeInteger(total)) {
    throw new HttpError(400, "Content-Range values must be safe integers", "INVALID_CONTENT_RANGE");
  }

  if (start < 0 || end < start || total <= 0 || end >= total) {
    throw new HttpError(416, "Content-Range values are outside the upload bounds", "INVALID_CONTENT_RANGE");
  }

  return { start, end, total };
}

export function rangeLength(range: ContentRange): number {
  return range.end - range.start + 1;
}

export function coalesceRanges(ranges: Array<[number, number]>): Array<[number, number]> {
  const sorted = [...ranges].sort((a, b) => a[0] - b[0]);
  const merged: Array<[number, number]> = [];

  for (const [start, end] of sorted) {
    const last = merged.at(-1);
    if (!last || start > last[1] + 1) {
      merged.push([start, end]);
      continue;
    }

    last[1] = Math.max(last[1], end);
  }

  return merged;
}

export function uploadIsComplete(ranges: Array<[number, number]>, total: number): boolean {
  const merged = coalesceRanges(ranges);
  return merged.length === 1 && merged[0][0] === 0 && merged[0][1] === total - 1;
}

export function nextMissingOffset(ranges: Array<[number, number]>): number {
  let cursor = 0;
  for (const [start, end] of coalesceRanges(ranges)) {
    if (start > cursor) {
      return cursor;
    }
    cursor = Math.max(cursor, end + 1);
  }
  return cursor;
}
