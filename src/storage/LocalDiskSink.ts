import path from "node:path";
import { AtomicFileWritable } from "./AtomicFileWritable.js";
import type { StorageSink, StorageWriteMeta } from "./types.js";
import { safeFileComponent } from "../utils/id.js";

export class LocalDiskSink implements StorageSink {
  readonly name = "local";

  constructor(private readonly rootDir: string) {}

  createWriteStream(meta: StorageWriteMeta): AtomicFileWritable {
    const extension = `${meta.compressed ? ".gz" : ""}${meta.encrypted ? ".enc" : ""}` || ".bin";
    const fileName = `${safeFileComponent(meta.uploadId)}${extension}`;
    return new AtomicFileWritable(path.join(this.rootDir, "storage", "local", fileName));
  }
}
