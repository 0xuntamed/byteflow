import { strict as assert } from "node:assert";
import { readFile, rm } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { once } from "node:events";
import test from "node:test";
import { loadConfig } from "../src/config.js";
import { createMetricsRegistry } from "../src/metrics/metrics.js";
import { TcpIngestionServer } from "../src/tcp/index.js";

test("TcpIngestionServer writes valid JSON lines and skips invalid lines", async () => {
  const dataDir = path.join(tmpdir(), `byteflow-tcp-${Date.now()}`);
  const config = loadConfig({
    DATA_DIR: dataDir,
    TCP_BATCH_SIZE: "2",
    TCP_BATCH_FLUSH_MS: "10"
  });
  const registry = createMetricsRegistry();
  const server = new TcpIngestionServer(config, registry);
  const address = await server.listen(0, "127.0.0.1");
  const socket = net.createConnection({ host: "127.0.0.1", port: address.port });

  try {
    await once(socket, "connect");
    socket.end('{"level":"info","message":"one"}\nnot-json\n{"level":"warn","message":"two"}\n');
    await once(socket, "close");
    const contents = await readFile(path.join(dataDir, "tcp", "events.ndjson"), "utf8");
    assert.equal(contents, '{"level":"info","message":"one"}\n{"level":"warn","message":"two"}\n');
    assert.match(registry.renderPrometheus(), /byteflow_tcp_lines_total\{status="invalid"\} 1/);
  } finally {
    socket.destroy();
    await server.close();
    await rm(dataDir, { recursive: true, force: true });
  }
});
