import { strict as assert } from "node:assert";
import { readFile, rm } from "node:fs/promises";
import net from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { once } from "node:events";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";
import test from "node:test";
import { LocalDiskSink, NullSink, TCPForwardSink } from "../src/storage/index.js";

test("LocalDiskSink writes atomically to local storage", async () => {
  const dir = path.join(tmpdir(), `byteflow-local-${Date.now()}`);
  const sink = new LocalDiskSink(dir);

  try {
    await pipeline(Readable.from(["abc"]), sink.createWriteStream({ uploadId: "unit", compressed: false }));
    const contents = await readFile(path.join(dir, "storage", "local", "unit.bin"), "utf8");
    assert.equal(contents, "abc");
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test("NullSink drains bytes", async () => {
  const sink = new NullSink();
  await pipeline(Readable.from([Buffer.alloc(1024)]), sink.createWriteStream({ uploadId: "null" }));
});

test("TCPForwardSink forwards bytes to a TCP server", async () => {
  const received: Buffer[] = [];
  let resolveServerEnd: () => void;
  const serverEnd = new Promise<void>((resolve) => {
    resolveServerEnd = resolve;
  });
  const server = net.createServer((socket) => {
    socket.on("data", (chunk) => received.push(Buffer.from(chunk)));
    socket.on("end", () => resolveServerEnd());
  });

  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert(address && typeof address !== "string");

  try {
    const sink = new TCPForwardSink("127.0.0.1", address.port);
    await pipeline(Readable.from(["forwarded"]), sink.createWriteStream({ uploadId: "tcp" }));
    await serverEnd;
    assert.equal(Buffer.concat(received).toString("utf8"), "forwarded");
  } finally {
    server.close();
  }
});
