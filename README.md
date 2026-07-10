# ByteFlow: Distributed Stream Processing Gateway

ByteFlow is a Node.js 22 + TypeScript backend that demonstrates stream-safe multi-GB upload handling, raw TCP ingestion, custom transforms, worker-thread offloading, resumable uploads, pluggable storage sinks, and Prometheus/Grafana observability.

The runtime path is intentionally close to Node internals: native `http`, native `net`, `stream/promises.pipeline`, Transform streams, Worker Threads, kernel-backed TCP sockets, and filesystem manifests.

## Quick Start

On this Windows machine, use `npm.cmd` because PowerShell blocks the npm `.ps1` shim:

```powershell
npm.cmd install
npm.cmd run build
npm.cmd test
npm.cmd start
```

The default services are:

```txt
HTTP:    http://127.0.0.1:8080
Metrics: http://127.0.0.1:8080/metrics
TCP:     tcp://127.0.0.1:9000
```

## HTTP API

Upload a regular stream:

```powershell
curl.exe -X POST "http://127.0.0.1:8080/upload?sink=local" --data-binary "@large-file.bin"
```

Upload resumable chunks:

```powershell
curl.exe -X POST "http://127.0.0.1:8080/upload?sink=local" `
  -H "Upload-Id: demo-1" `
  -H "Content-Range: bytes 0-4/10" `
  --data-binary "hello"

curl.exe -X POST "http://127.0.0.1:8080/upload?sink=local" `
  -H "Upload-Id: demo-1" `
  -H "Content-Range: bytes 5-9/10" `
  --data-binary "world"
```

Check upload state:

```powershell
curl.exe http://127.0.0.1:8080/uploads/demo-1
```

Run a worker-thread job:

```powershell
curl.exe -X POST http://127.0.0.1:8080/workers/jobs `
  -H "Content-Type: application/json" `
  -d "{\"type\":\"compressionBenchmark\",\"payload\":{\"bytes\":1048576,\"iterations\":5}}"
```

## TCP Ingestion

Each TCP connection is processed as a stream:

```txt
socket -> LineParserTransform -> JsonValidatorTransform -> BatchWriterTransform
```

Send JSON lines:

```powershell
npm.cmd run smoke:tcp
```

Accepted input is one JSON object per line:

```json
{"level":"info","message":"hello","timestamp":"2026-07-10T00:00:00.000Z"}
```

Invalid JSON lines are counted and skipped without crashing the connection.

## Storage Sinks

Choose a sink with `POST /upload?sink=<name>`:

```txt
local  -> atomic temp-file then rename under data/storage/local
null   -> drains bytes for benchmarking
tcp    -> forwards processed bytes to TCP_FORWARD_HOST:TCP_FORWARD_PORT
s3     -> optional AWS SDK v3 multipart upload when S3_BUCKET is configured
```

Local runtime data is stored under `data/` and ignored by git.

## Observability

Prometheus metrics include:

```txt
readableLength / writableLength / highWaterMark
drain events
pause / resume counts
event-loop lag
memory usage
upload throughput
active uploads
TCP line validation counts
worker queue depth
```

Start the full local observability stack:

```powershell
docker compose up --build
```

Then open:

```txt
Grafana:    http://127.0.0.1:3000  admin/admin
Prometheus: http://127.0.0.1:9090
```

## Smoke Tests

Generate a large upload stream without creating a large fixture file:

```powershell
npm.cmd run smoke:upload
```

Useful overrides:

```powershell
$env:BYTEFLOW_URL="http://127.0.0.1:8080/upload?sink=null"
$env:SMOKE_BYTES="1073741824"
$env:SMOKE_CHUNK_BYTES="1048576"
npm.cmd run smoke:upload
```

## Design Notes

- Uploads use `pipeline()` so backpressure and teardown flow through the entire chain.
- Resumable uploads persist chunk manifests under `data/uploads/<uploadId>/manifest.json`.
- Chunks are merged only after the manifest has a complete contiguous byte range.
- CPU-heavy demo jobs run in worker threads through a bounded worker pool.
- Local disk writes are atomic: processed output is written to a `.part-*` file and renamed only after the stream finishes.
