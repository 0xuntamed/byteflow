import http from "node:http";
import { mkdir } from "node:fs/promises";
import { loadConfig } from "./config.js";
import { createHttpServer } from "./http/index.js";
import { createMetricsRegistry, startRuntimeMetrics } from "./metrics/metrics.js";
import { ResumableUploadStore } from "./resumable/index.js";
import { TcpIngestionServer } from "./tcp/index.js";
import { WorkerPool } from "./workers/index.js";

const config = loadConfig();
await mkdir(config.dataDir, { recursive: true });

const registry = createMetricsRegistry();
const stopRuntimeMetrics = startRuntimeMetrics(registry);
const resumableStore = new ResumableUploadStore(config.dataDir);
const workerPool = new WorkerPool(config.workerCount, registry);
const httpServer = createHttpServer({
  config,
  registry,
  resumableStore,
  workerPool
});
const tcpServer = new TcpIngestionServer(config, registry);

await Promise.all([
  listenHttp(httpServer, config.httpPort, config.httpHost),
  tcpServer.listen(config.tcpPort, config.tcpHost)
]);

console.log(`ByteFlow HTTP gateway listening on http://${config.httpHost}:${config.httpPort}`);
console.log(`ByteFlow TCP ingestion listening on tcp://${config.tcpHost}:${config.tcpPort}`);
console.log(`Metrics available at http://${config.httpHost}:${config.httpPort}/metrics`);

let shuttingDown = false;
const shutdown = async (signal: NodeJS.Signals) => {
  if (shuttingDown) {
    return;
  }
  shuttingDown = true;
  console.log(`Received ${signal}; shutting down ByteFlow`);
  stopRuntimeMetrics();
  await Promise.allSettled([closeHttp(httpServer), tcpServer.close(), workerPool.close()]);
  process.exit(0);
};

process.once("SIGINT", shutdown);
process.once("SIGTERM", shutdown);

function listenHttp(server: http.Server, port: number, host: string): Promise<void> {
  return new Promise((resolve, reject) => {
    const onError = (error: Error) => {
      server.off("listening", onListening);
      reject(error);
    };
    const onListening = () => {
      server.off("error", onError);
      resolve();
    };

    server.once("error", onError);
    server.once("listening", onListening);
    server.listen(port, host);
  });
}

function closeHttp(server: http.Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((error) => (error ? reject(error) : resolve()));
  });
}
