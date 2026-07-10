import net from "node:net";
import path from "node:path";
import { pipeline } from "node:stream/promises";
import type { AppConfig } from "../config.js";
import type { MetricsRegistry } from "../metrics/metrics.js";
import { observeStream } from "../metrics/metrics.js";
import { BatchWriterTransform, JsonValidatorTransform, LineParserTransform } from "../streams/index.js";

export class TcpIngestionServer {
  private readonly server: net.Server;
  private connectionId = 0;

  constructor(
    private readonly config: AppConfig,
    private readonly registry: MetricsRegistry
  ) {
    this.server = net.createServer((socket) => {
      void this.handleSocket(socket);
    });
  }

  listen(port = this.config.tcpPort, host = this.config.tcpHost): Promise<{ host: string; port: number }> {
    return new Promise((resolve, reject) => {
      const onError = (error: Error) => {
        this.server.off("listening", onListening);
        reject(error);
      };
      const onListening = () => {
        this.server.off("error", onError);
        const address = this.server.address();
        if (!address || typeof address === "string") {
          resolve({ host, port });
          return;
        }
        resolve({ host: address.address, port: address.port });
      };

      this.server.once("error", onError);
      this.server.once("listening", onListening);
      this.server.listen(port, host);
    });
  }

  close(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.close((error) => (error ? reject(error) : resolve()));
    });
  }

  private async handleSocket(socket: net.Socket): Promise<void> {
    const id = this.connectionId;
    this.connectionId += 1;
    const streamName = `tcp-${id}`;
    const stopObserving = observeStream(this.registry, socket, streamName);
    this.registry.inc("byteflow_tcp_connections_active", {}, 1);

    try {
      await pipeline(
        socket,
        new LineParserTransform(),
        new JsonValidatorTransform(this.registry),
        new BatchWriterTransform({
          filePath: path.join(this.config.dataDir, "tcp", "events.ndjson"),
          batchSize: this.config.tcpBatchSize,
          flushMs: this.config.tcpBatchFlushMs,
          registry: this.registry
        })
      );
    } catch {
      socket.destroy();
    } finally {
      stopObserving();
      this.registry.inc("byteflow_tcp_connections_active", {}, -1);
    }
  }
}
