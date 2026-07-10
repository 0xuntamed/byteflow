import net from "node:net";
import type { StorageSink, StorageWriteMeta } from "./types.js";

export class TCPForwardSink implements StorageSink {
  readonly name = "tcp";

  constructor(
    private readonly host: string,
    private readonly port: number
  ) {}

  createWriteStream(_meta: StorageWriteMeta): net.Socket {
    return net.createConnection({ host: this.host, port: this.port });
  }
}
