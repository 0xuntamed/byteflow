import { StringDecoder } from "node:string_decoder";
import { Transform, type TransformCallback } from "node:stream";

export class LineParserTransform extends Transform {
  private readonly decoder = new StringDecoder("utf8");
  private buffered = "";

  constructor(private readonly maxLineBytes = 1024 * 1024) {
    super({ readableObjectMode: true });
  }

  override _transform(chunk: Buffer, encoding: BufferEncoding, callback: TransformCallback): void {
    this.buffered += this.decoder.write(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, encoding));
    const lines = this.buffered.split(/\n/);
    this.buffered = lines.pop() ?? "";

    for (const line of lines) {
      if (!this.pushLine(line, callback)) {
        return;
      }
    }

    callback();
  }

  override _flush(callback: TransformCallback): void {
    this.buffered += this.decoder.end();
    if (this.buffered.length > 0 && !this.pushLine(this.buffered, callback)) {
      return;
    }
    callback();
  }

  private pushLine(line: string, callback: TransformCallback): boolean {
    const normalized = line.endsWith("\r") ? line.slice(0, -1) : line;
    if (Buffer.byteLength(normalized) > this.maxLineBytes) {
      callback(new Error(`Line exceeded ${this.maxLineBytes} bytes`));
      return false;
    }

    if (normalized.length > 0) {
      this.push(normalized);
    }

    return true;
  }
}
