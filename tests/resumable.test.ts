import { strict as assert } from "node:assert";
import { readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import test from "node:test";
import { ResumableUploadStore } from "../src/resumable/index.js";

test("ResumableUploadStore records ranges and reads complete upload in order", async () => {
  const dir = path.join(tmpdir(), `byteflow-resume-${Date.now()}`);
  const store = new ResumableUploadStore(dir);

  try {
    await pipeline(Readable.from(["world"]), await store.prepareChunk("abc", { start: 5, end: 9, total: 10 }));
    await store.recordChunk("abc", { start: 5, end: 9, total: 10 }, 5, "chunk-two");

    await pipeline(Readable.from(["hello"]), await store.prepareChunk("abc", { start: 0, end: 4, total: 10 }));
    const manifest = await store.recordChunk("abc", { start: 0, end: 4, total: 10 }, 5, "chunk-one");

    assert.equal(manifest.status, "complete");
    assert.deepEqual(store.receivedRanges(manifest), [[0, 9]]);

    const chunks: Buffer[] = [];
    for await (const chunk of store.readChunks("abc")) {
      chunks.push(chunk);
    }
    assert.equal(Buffer.concat(chunks).toString("utf8"), "helloworld");

    const rawManifest = await readFile(path.join(dir, "uploads", "abc", "manifest.json"), "utf8");
    assert.match(rawManifest, /"status": "complete"/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("ResumableUploadStore rejects overlapping non-identical ranges", async () => {
  const dir = path.join(tmpdir(), `byteflow-resume-overlap-${Date.now()}`);
  const store = new ResumableUploadStore(dir);

  try {
    await pipeline(Readable.from(["hello"]), await store.prepareChunk("abc", { start: 0, end: 4, total: 10 }));
    await store.recordChunk("abc", { start: 0, end: 4, total: 10 }, 5, "chunk-one");

    await assert.rejects(() => store.prepareChunk("abc", { start: 3, end: 7, total: 10 }), /overlaps/);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});
