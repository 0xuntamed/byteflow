import { Writable, type WritableOptions } from "node:stream";
import type { StorageSink, StorageWriteMeta } from "./types.js";

class NullWritable extends Writable {
  constructor(options: WritableOptions = {}) {
    super(options);
  }

  override _write(_chunk: Buffer, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void {
    callback();
  }
}

export class NullSink implements StorageSink {
  readonly name = "null";

  createWriteStream(_meta: StorageWriteMeta): Writable {
    return new NullWritable();
  }
}
