import type { AppConfig } from "../config.js";
import { HttpError } from "../utils/errors.js";
import { LocalDiskSink } from "./LocalDiskSink.js";
import { NullSink } from "./NullSink.js";
import { S3Sink } from "./S3Sink.js";
import { TCPForwardSink } from "./TCPForwardSink.js";
import type { StorageSink, StorageSinkName } from "./types.js";

export function createStorageSink(name: string | undefined, config: AppConfig): StorageSink {
  const sinkName = normalizeSinkName(name);

  switch (sinkName) {
    case "local":
      return new LocalDiskSink(config.dataDir);
    case "null":
      return new NullSink();
    case "tcp":
      return new TCPForwardSink(config.tcpForwardHost, config.tcpForwardPort);
    case "s3":
      return new S3Sink(config);
  }
}

export function normalizeSinkName(name: string | undefined): StorageSinkName {
  if (!name || name === "") {
    return "local";
  }

  if (name === "local" || name === "null" || name === "tcp" || name === "s3") {
    return name;
  }

  throw new HttpError(400, `Unsupported sink '${name}'`, "UNSUPPORTED_SINK");
}
