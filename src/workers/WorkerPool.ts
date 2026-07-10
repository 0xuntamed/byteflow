import { Worker } from "node:worker_threads";
import { randomUUID } from "node:crypto";
import type { MetricsRegistry } from "../metrics/metrics.js";
import type { WorkerJob, WorkerJobResult, WorkerJobType } from "../types.js";

interface QueueItem {
  job: WorkerJob;
  resolve: (result: WorkerJobResult) => void;
  reject: (error: Error) => void;
}

interface WorkerState {
  worker: Worker;
  busy: boolean;
  current?: QueueItem;
}

export class WorkerPool {
  private readonly queue: QueueItem[] = [];
  private readonly workers: WorkerState[] = [];
  private closed = false;

  constructor(
    size: number,
    private readonly registry: MetricsRegistry
  ) {
    const workerCount = Math.max(1, size);
    for (let index = 0; index < workerCount; index += 1) {
      this.workers.push(this.createWorker());
    }
    this.publishQueueDepth();
  }

  run(type: WorkerJobType, payload: unknown): Promise<WorkerJobResult> {
    if (this.closed) {
      return Promise.reject(new Error("Worker pool is closed"));
    }

    return new Promise((resolve, reject) => {
      this.queue.push({
        job: {
          id: randomUUID(),
          type,
          payload
        },
        resolve,
        reject
      });
      this.publishQueueDepth();
      this.dispatch();
    });
  }

  async close(): Promise<void> {
    this.closed = true;
    for (const item of this.queue.splice(0)) {
      item.reject(new Error("Worker pool closed before job started"));
    }
    await Promise.all(this.workers.map((state) => state.worker.terminate()));
    this.publishQueueDepth();
  }

  private createWorker(): WorkerState {
    const state: WorkerState = {
      worker: new Worker(new URL("./worker-runtime.js", import.meta.url)),
      busy: false
    };

    state.worker.on("message", (result: WorkerJobResult) => {
      const current = state.current;
      state.current = undefined;
      state.busy = false;

      if (current) {
        this.registry.inc("byteflow_worker_jobs_total", {
          type: current.job.type,
          status: result.ok ? "success" : "failed"
        });
        current.resolve(result);
      }

      this.dispatch();
    });

    state.worker.on("error", (error) => {
      const current = state.current;
      state.current = undefined;
      state.busy = false;
      if (current) {
        this.registry.inc("byteflow_worker_jobs_total", { type: current.job.type, status: "failed" });
        current.reject(error);
      }
    });

    state.worker.on("exit", (code) => {
      if (!this.closed && code !== 0) {
        const index = this.workers.indexOf(state);
        if (index >= 0) {
          this.workers[index] = this.createWorker();
        }
      }
    });

    return state;
  }

  private dispatch(): void {
    for (const state of this.workers) {
      if (state.busy) {
        continue;
      }

      const next = this.queue.shift();
      if (!next) {
        break;
      }

      state.busy = true;
      state.current = next;
      state.worker.postMessage(next.job);
    }

    this.publishQueueDepth();
  }

  private publishQueueDepth(): void {
    this.registry.set("byteflow_worker_queue_depth", {}, this.queue.length);
  }
}
