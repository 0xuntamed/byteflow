import http from "node:http";
import { Readable } from "node:stream";
import { pipeline } from "node:stream/promises";

const target = new URL(process.env.BYTEFLOW_URL ?? "http://127.0.0.1:8080/upload?sink=null");
const totalBytes = Number(process.env.SMOKE_BYTES ?? 128 * 1024 * 1024);
const chunkBytes = Number(process.env.SMOKE_CHUNK_BYTES ?? 1024 * 1024);

class GeneratedUpload extends Readable {
  private sent = 0;

  override _read(): void {
    if (this.sent >= totalBytes) {
      this.push(null);
      return;
    }

    const nextSize = Math.min(chunkBytes, totalBytes - this.sent);
    this.sent += nextSize;
    this.push(Buffer.alloc(nextSize, "b"));
  }
}

const response = await new Promise<{ statusCode: number; body: string }>((resolve, reject) => {
  const request = http.request(
    target,
    {
      method: "POST",
      headers: {
        "content-length": String(totalBytes)
      }
    },
    (incoming) => {
      const chunks: Buffer[] = [];
      incoming.on("data", (chunk) => chunks.push(Buffer.from(chunk)));
      incoming.on("end", () => {
        resolve({
          statusCode: incoming.statusCode ?? 0,
          body: Buffer.concat(chunks).toString("utf8")
        });
      });
    }
  );

  request.on("error", reject);
  pipeline(new GeneratedUpload(), request).catch(reject);
});

console.log(`Upload smoke test completed with HTTP ${response.statusCode}`);
console.log(response.body);
