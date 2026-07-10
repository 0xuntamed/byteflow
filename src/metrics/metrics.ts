import { monitorEventLoopDelay } from "node:perf_hooks";
import type { EventEmitter } from "node:events";
import type { Readable } from "node:stream";

type Labels = Record<string, string | number | boolean | undefined>;
type MetricKind = "counter" | "gauge" | "histogram";

interface MetricDefinition {
  name: string;
  help: string;
  kind: MetricKind;
  buckets?: number[];
}

interface HistogramValues {
  sum: number;
  count: number;
  buckets: Map<number, number>;
}

export class MetricsRegistry {
  private readonly definitions = new Map<string, MetricDefinition>();
  private readonly values = new Map<string, number>();
  private readonly histograms = new Map<string, HistogramValues>();

  counter(name: string, help: string): void {
    this.define({ name, help, kind: "counter" });
  }

  gauge(name: string, help: string): void {
    this.define({ name, help, kind: "gauge" });
  }

  histogram(name: string, help: string, buckets: number[]): void {
    this.define({ name, help, kind: "histogram", buckets });
  }

  inc(name: string, labels: Labels = {}, by = 1): void {
    const key = metricKey(name, labels);
    this.values.set(key, (this.values.get(key) ?? 0) + by);
  }

  set(name: string, labels: Labels = {}, value: number): void {
    this.values.set(metricKey(name, labels), value);
  }

  observe(name: string, labels: Labels = {}, value: number): void {
    const definition = this.definitions.get(name);
    if (!definition || definition.kind !== "histogram" || !definition.buckets) {
      throw new Error(`Histogram metric '${name}' has not been registered`);
    }

    const key = metricKey(name, labels);
    let current = this.histograms.get(key);
    if (!current) {
      current = {
        sum: 0,
        count: 0,
        buckets: new Map(definition.buckets.map((bucket) => [bucket, 0]))
      };
      this.histograms.set(key, current);
    }

    current.sum += value;
    current.count += 1;
    for (const bucket of definition.buckets) {
      if (value <= bucket) {
        current.buckets.set(bucket, (current.buckets.get(bucket) ?? 0) + 1);
      }
    }
  }

  renderPrometheus(): string {
    const lines: string[] = [];

    for (const definition of this.definitions.values()) {
      lines.push(`# HELP ${definition.name} ${definition.help}`);
      lines.push(`# TYPE ${definition.name} ${definition.kind}`);

      if (definition.kind === "histogram") {
        for (const [key, values] of this.histograms.entries()) {
          const parsed = parseMetricKey(key);
          if (parsed.name !== definition.name) {
            continue;
          }

          for (const bucket of definition.buckets ?? []) {
            lines.push(
              `${definition.name}_bucket${formatLabels({ ...parsed.labels, le: bucket })} ${values.buckets.get(bucket) ?? 0}`
            );
          }
          lines.push(`${definition.name}_bucket${formatLabels({ ...parsed.labels, le: "+Inf" })} ${values.count}`);
          lines.push(`${definition.name}_sum${formatLabels(parsed.labels)} ${values.sum}`);
          lines.push(`${definition.name}_count${formatLabels(parsed.labels)} ${values.count}`);
        }
        continue;
      }

      for (const [key, value] of this.values.entries()) {
        const parsed = parseMetricKey(key);
        if (parsed.name === definition.name) {
          lines.push(`${definition.name}${formatLabels(parsed.labels)} ${value}`);
        }
      }
    }

    return `${lines.join("\n")}\n`;
  }

  private define(definition: MetricDefinition): void {
    if (!this.definitions.has(definition.name)) {
      this.definitions.set(definition.name, definition);
    }
  }
}

export function createMetricsRegistry(): MetricsRegistry {
  const registry = new MetricsRegistry();
  registry.counter("byteflow_http_requests_total", "HTTP requests handled by route and status.");
  registry.counter("byteflow_uploads_total", "Uploads handled by status and sink.");
  registry.counter("byteflow_upload_bytes_total", "Upload bytes received by sink.");
  registry.gauge("byteflow_active_uploads", "Number of uploads currently being processed.");
  registry.histogram("byteflow_upload_duration_seconds", "Upload request duration in seconds.", [
    0.1,
    0.5,
    1,
    2.5,
    5,
    10,
    30,
    60,
    300
  ]);
  registry.gauge("byteflow_stream_readable_length", "Current readable buffer length for observed streams.");
  registry.gauge("byteflow_stream_writable_length", "Current writable buffer length for observed streams.");
  registry.gauge("byteflow_stream_readable_high_water_mark", "Readable highWaterMark for observed streams.");
  registry.gauge("byteflow_stream_writable_high_water_mark", "Writable highWaterMark for observed streams.");
  registry.counter("byteflow_stream_drain_events_total", "Drain events emitted by observed streams.");
  registry.counter("byteflow_stream_pause_total", "Pause calls observed on streams.");
  registry.counter("byteflow_stream_resume_total", "Resume calls observed on streams.");
  registry.gauge("byteflow_stream_throughput_bytes_per_second", "Throughput for measured stream stages.");
  registry.gauge("byteflow_event_loop_lag_seconds", "Mean event-loop lag in seconds.");
  registry.gauge("byteflow_memory_rss_bytes", "Resident set size in bytes.");
  registry.gauge("byteflow_memory_heap_used_bytes", "V8 heap used in bytes.");
  registry.gauge("byteflow_tcp_connections_active", "Active TCP ingestion connections.");
  registry.counter("byteflow_tcp_lines_total", "TCP lines by parse status.");
  registry.counter("byteflow_tcp_batches_total", "TCP batches flushed by writer.");
  registry.counter("byteflow_virus_scans_total", "Mock virus scan outcomes.");
  registry.gauge("byteflow_worker_queue_depth", "Worker thread job queue depth.");
  registry.counter("byteflow_worker_jobs_total", "Worker jobs by type and status.");
  registry.counter("byteflow_resumable_uploads_total", "Resumable upload transitions by status.");
  return registry;
}

export function startRuntimeMetrics(registry: MetricsRegistry): () => void {
  const histogram = monitorEventLoopDelay({ resolution: 20 });
  histogram.enable();

  const interval = setInterval(() => {
    const memory = process.memoryUsage();
    registry.set("byteflow_event_loop_lag_seconds", {}, Number.isFinite(histogram.mean) ? histogram.mean / 1e9 : 0);
    registry.set("byteflow_memory_rss_bytes", {}, memory.rss);
    registry.set("byteflow_memory_heap_used_bytes", {}, memory.heapUsed);
    histogram.reset();
  }, 1000);

  interval.unref();

  return () => {
    clearInterval(interval);
    histogram.disable();
  };
}

export function observeStream(
  registry: MetricsRegistry,
  stream: ObservableStream,
  streamName: string
): () => void {
  const labels = { stream: streamName };
  const onDrain = () => registry.inc("byteflow_stream_drain_events_total", labels);

  stream.on?.("drain", onDrain);

  const originalPause = typeof stream.pause === "function" ? stream.pause.bind(stream) : undefined;
  const originalResume = typeof stream.resume === "function" ? stream.resume.bind(stream) : undefined;

  if (originalPause) {
    stream.pause = function patchedPause(this: Readable) {
      registry.inc("byteflow_stream_pause_total", labels);
      return originalPause();
    } as typeof stream.pause;
  }

  if (originalResume) {
    stream.resume = function patchedResume(this: Readable) {
      registry.inc("byteflow_stream_resume_total", labels);
      return originalResume();
    } as typeof stream.resume;
  }

  const interval = setInterval(() => {
    const sample = stream as {
      readableLength?: number;
      writableLength?: number;
      readableHighWaterMark?: number;
      writableHighWaterMark?: number;
    };

    if (typeof sample.readableLength === "number") {
      registry.set("byteflow_stream_readable_length", labels, sample.readableLength);
    }
    if (typeof sample.writableLength === "number") {
      registry.set("byteflow_stream_writable_length", labels, sample.writableLength);
    }
    if (typeof sample.readableHighWaterMark === "number") {
      registry.set("byteflow_stream_readable_high_water_mark", labels, sample.readableHighWaterMark);
    }
    if (typeof sample.writableHighWaterMark === "number") {
      registry.set("byteflow_stream_writable_high_water_mark", labels, sample.writableHighWaterMark);
    }
  }, 500);

  interval.unref();

  return () => {
    clearInterval(interval);
    stream.off?.("drain", onDrain);
    if (originalPause) {
      stream.pause = originalPause as typeof stream.pause;
    }
    if (originalResume) {
      stream.resume = originalResume as typeof stream.resume;
    }
  };
}

interface ObservableStream extends EventEmitter {
  readableLength?: number;
  writableLength?: number;
  readableHighWaterMark?: number;
  writableHighWaterMark?: number;
  pause?: Readable["pause"];
  resume?: Readable["resume"];
}

function metricKey(name: string, labels: Labels): string {
  const normalized = Object.entries(labels)
    .filter(([, value]) => value !== undefined)
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, value]) => [key, String(value)]);

  return JSON.stringify({ name, labels: Object.fromEntries(normalized) });
}

function parseMetricKey(key: string): { name: string; labels: Record<string, string> } {
  return JSON.parse(key) as { name: string; labels: Record<string, string> };
}

function formatLabels(labels: Labels): string {
  const entries = Object.entries(labels).filter(([, value]) => value !== undefined);
  if (entries.length === 0) {
    return "";
  }

  return `{${entries
    .sort(([left], [right]) => left.localeCompare(right))
    .map(([key, value]) => `${key}="${String(value).replaceAll("\\", "\\\\").replaceAll("\"", "\\\"")}"`)
    .join(",")}}`;
}
