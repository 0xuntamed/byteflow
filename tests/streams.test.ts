import { strict as assert } from "node:assert";
import { readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { Readable, Writable } from "node:stream";
import { pipeline } from "node:stream/promises";
import test from "node:test";
import { createMetricsRegistry } from "../src/metrics/metrics.js";
import {
  BatchWriterTransform,
  ChunkHasherTransform,
  ChunkMetricsTransform,
  JsonValidatorTransform,
  LineParserTransform,
  MaxBytesTransform,
  VirusScanMockTransform
} from "../src/streams/index.js";

test("ChunkHasherTransform passes bytes through and exposes digest", async () => {
  const hasher = new ChunkHasherTransform();
  const output = await collectBytes(Readable.from([Buffer.from("hel"), Buffer.from("lo")]), hasher);

  assert.equal(output.toString("utf8"), "hello");
  assert.equal(hasher.bytesHashed, 5);
  assert.equal(hasher.chunksHashed, 2);
  assert.equal(hasher.digest(), "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
});

test("VirusScanMockTransform detects signatures across chunk boundaries", async () => {
  const scanner = new VirusScanMockTransform(["MALWARE"]);
  await assert.rejects(
    () => collectBytes(Readable.from([Buffer.from("MAL"), Buffer.from("WARE")]), scanner),
    /Mock malware signature detected/
  );
});

test("LineParserTransform and JsonValidatorTransform parse valid JSON and skip invalid lines", async () => {
  const registry = createMetricsRegistry();
  const records = await collectObjects(
    Readable.from(['{"level":"info"}\nnot-json\n{"level":"warn"}\n']),
    new LineParserTransform(),
    new JsonValidatorTransform(registry)
  );

  assert.deepEqual(records, [{ level: "info" }, { level: "warn" }]);
  const metrics = registry.renderPrometheus();
  assert.match(metrics, /byteflow_tcp_lines_total\{status="valid"\} 2/);
  assert.match(metrics, /byteflow_tcp_lines_total\{status="invalid"\} 1/);
});

test("MaxBytesTransform rejects oversized streams", async () => {
  await assert.rejects(
    () => collectBytes(Readable.from([Buffer.alloc(6)]), new MaxBytesTransform({ maxBytes: 5 })),
    /maximum size/
  );
});

test("ChunkMetricsTransform publishes throughput", async () => {
  const registry = createMetricsRegistry();
  const metrics = new ChunkMetricsTransform({ name: "unit", registry });
  await collectBytes(Readable.from([Buffer.alloc(10)]), metrics);

  assert.equal(metrics.bytesSeen, 10);
  assert.match(registry.renderPrometheus(), /byteflow_stream_throughput_bytes_per_second\{stream="unit"\}/);
});

test("BatchWriterTransform flushes object batches as JSON lines", async () => {
  const dir = path.join(tmpdir(), `byteflow-batch-${Date.now()}`);
  const filePath = path.join(dir, "events.ndjson");

  try {
    await pipeline(
      Readable.from([{ a: 1 }, { b: 2 }, { c: 3 }]),
      new BatchWriterTransform({ filePath, batchSize: 2, flushMs: 10 })
    );

    const contents = await readFile(filePath, "utf8");
    assert.equal(contents, '{"a":1}\n{"b":2}\n{"c":3}\n');
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

async function collectBytes(source: Readable, ...stages: Array<NodeJS.ReadWriteStream>): Promise<Buffer> {
  const chunks: Buffer[] = [];
  await pipeline([
    source,
    ...stages,
    new Writable({
      write(chunk, _encoding, callback) {
        chunks.push(Buffer.from(chunk));
        callback();
      }
    })
  ]);
  return Buffer.concat(chunks);
}

async function collectObjects(source: Readable, ...stages: Array<NodeJS.ReadWriteStream>): Promise<unknown[]> {
  const records: unknown[] = [];
  await pipeline([
    source,
    ...stages,
    new Writable({
      objectMode: true,
      write(record, _encoding, callback) {
        records.push(record);
        callback();
      }
    })
  ]);
  return records;
}
