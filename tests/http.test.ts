import { createHash } from "node:crypto";
import http from "node:http";
import { strict as assert } from "node:assert";
import { mkdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { once } from "node:events";
import test from "node:test";
import { loadConfig } from "../src/config.js";
import { createHttpServer } from "../src/http/index.js";
import { createMetricsRegistry } from "../src/metrics/metrics.js";
import { ResumableUploadStore } from "../src/resumable/index.js";
import { WorkerPool } from "../src/workers/index.js";

test("HTTP upload route streams a complete upload to the null sink", async () => {
  const app = await startTestHttpServer();

  try {
    const response = await fetch(`${app.baseUrl}/upload?sink=null`, {
      method: "POST",
      body: Buffer.from("hello"),
      headers: {
        "content-length": "5"
      }
    });
    const body = (await response.json()) as { status: string; sha256: string };

    assert.equal(response.status, 200);
    assert.equal(body.status, "complete");
    assert.equal(body.sha256, sha256("hello"));
  } finally {
    await app.close();
  }
});

test("HTTP upload route supports resumable ranges", async () => {
  const app = await startTestHttpServer();

  try {
    const first = await fetch(`${app.baseUrl}/upload?sink=null`, {
      method: "POST",
      body: Buffer.from("hello"),
      headers: {
        "upload-id": "resume-unit",
        "content-range": "bytes 0-4/10",
        "content-length": "5"
      }
    });
    assert.equal(first.status, 202);
    assert.equal(((await first.json()) as { status: string }).status, "partial");

    const second = await fetch(`${app.baseUrl}/upload?sink=null`, {
      method: "POST",
      body: Buffer.from("world"),
      headers: {
        "upload-id": "resume-unit",
        "content-range": "bytes 5-9/10",
        "content-length": "5"
      }
    });
    const complete = (await second.json()) as { status: string; sha256: string; bytesReceived: number };

    assert.equal(second.status, 200);
    assert.equal(complete.status, "complete");
    assert.equal(complete.bytesReceived, 10);
    assert.equal(complete.sha256, sha256("helloworld"));
  } finally {
    await app.close();
  }
});

test("HTTP upload route enforces max upload size", async () => {
  const app = await startTestHttpServer({ MAX_UPLOAD_BYTES: "5" });

  try {
    const response = await fetch(`${app.baseUrl}/upload?sink=null`, {
      method: "POST",
      body: Buffer.alloc(6),
      headers: {
        "content-length": "6"
      }
    });
    assert.equal(response.status, 413);
  } finally {
    await app.close();
  }
});

test("HTTP worker job route runs a worker job", async () => {
  const app = await startTestHttpServer();

  try {
    const response = await fetch(`${app.baseUrl}/workers/jobs`, {
      method: "POST",
      body: JSON.stringify({
        type: "malwareSignatureScan",
        payload: { data: "clean log line" }
      }),
      headers: {
        "content-type": "application/json"
      }
    });
    const body = (await response.json()) as { ok: boolean; result: { clean: boolean } };
    assert.equal(response.status, 200);
    assert.equal(body.ok, true);
    assert.equal(body.result.clean, true);
  } finally {
    await app.close();
  }
});

async function startTestHttpServer(overrides: NodeJS.ProcessEnv = {}): Promise<{
  baseUrl: string;
  close: () => Promise<void>;
}> {
  const dataDir = path.join(tmpdir(), `byteflow-http-${Date.now()}-${Math.random().toString(16).slice(2)}`);
  await mkdir(dataDir, { recursive: true });
  const config = loadConfig({
    DATA_DIR: dataDir,
    HTTP_PORT: "0",
    TCP_PORT: "0",
    WORKER_COUNT: "1",
    ...overrides
  });
  const registry = createMetricsRegistry();
  const resumableStore = new ResumableUploadStore(config.dataDir);
  const workerPool = new WorkerPool(1, registry);
  const server = createHttpServer({ config, registry, resumableStore, workerPool });

  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");

  return {
    baseUrl: `http://127.0.0.1:${address.port}`,
    close: async () => {
      await workerPool.close();
      await new Promise<void>((resolve, reject) => {
        server.close((error) => (error ? reject(error) : resolve()));
      });
      await rm(dataDir, { recursive: true, force: true });
    }
  };
}

function sha256(value: string): string {
  return createHash("sha256").update(value).digest("hex");
}
