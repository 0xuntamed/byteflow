import http, { type IncomingMessage, type ServerResponse } from "node:http";
import type { AppConfig } from "../config.js";
import type { MetricsRegistry } from "../metrics/metrics.js";
import type { ResumableUploadStore } from "../resumable/index.js";
import type { WorkerPool } from "../workers/index.js";
import { errorMessage, statusCodeForError } from "../utils/errors.js";
import { headerValue, readJsonBody, sendJson, sendText } from "../utils/http.js";
import { createUploadId } from "../utils/id.js";
import { UploadHandler } from "./uploadHandler.js";
import type { WorkerJobType } from "../types.js";

export interface HttpServerDependencies {
  config: AppConfig;
  registry: MetricsRegistry;
  resumableStore: ResumableUploadStore;
  workerPool: WorkerPool;
}

export function createHttpServer(dependencies: HttpServerDependencies): http.Server {
  const uploadHandler = new UploadHandler(
    dependencies.config,
    dependencies.registry,
    dependencies.resumableStore
  );

  return http.createServer(async (request, response) => {
    const url = new URL(request.url ?? "/", `http://${request.headers.host ?? "localhost"}`);
    const route = routeName(request, url);

    try {
      await routeRequest({
        request,
        response,
        url,
        route,
        uploadHandler,
        ...dependencies
      });
    } catch (error) {
      sendJson(response, statusCodeForError(error), {
        error: {
          message: errorMessage(error),
          statusCode: statusCodeForError(error)
        }
      });
    } finally {
      dependencies.registry.inc("byteflow_http_requests_total", {
        method: request.method ?? "UNKNOWN",
        route,
        status: response.statusCode
      });
    }
  });
}

async function routeRequest(input: {
  request: IncomingMessage;
  response: ServerResponse;
  url: URL;
  route: string;
  uploadHandler: UploadHandler;
  config: AppConfig;
  registry: MetricsRegistry;
  resumableStore: ResumableUploadStore;
  workerPool: WorkerPool;
}): Promise<void> {
  const { request, response, url } = input;
  const method = request.method ?? "GET";

  if (method === "GET" && url.pathname === "/health") {
    sendJson(response, 200, {
      status: "ok",
      service: "byteflow",
      timestamp: new Date().toISOString()
    });
    return;
  }

  if (method === "GET" && url.pathname === "/metrics") {
    sendText(response, 200, input.registry.renderPrometheus(), "text/plain; version=0.0.4; charset=utf-8");
    return;
  }

  if (method === "POST" && url.pathname === "/upload") {
    await input.uploadHandler.handle(request, response, url);
    return;
  }

  const uploadMatch = /^\/uploads\/([^/]+)$/.exec(url.pathname);
  if (uploadMatch && method === "GET") {
    const uploadId = createUploadId(decodeURIComponent(uploadMatch[1]));
    sendJson(response, 200, await input.resumableStore.getStatus(uploadId));
    return;
  }

  if (uploadMatch && method === "DELETE") {
    const uploadId = createUploadId(decodeURIComponent(uploadMatch[1]));
    await input.resumableStore.deleteUpload(uploadId);
    sendJson(response, 200, { uploadId, status: "deleted" });
    return;
  }

  if (method === "POST" && url.pathname === "/workers/jobs") {
    const body = await readJsonBody<{ type?: WorkerJobType; payload?: unknown }>(request, 256 * 1024);
    if (!isWorkerJobType(body.type)) {
      sendJson(response, 400, {
        error: {
          message: "Worker job type must be one of compressionBenchmark, checksumValidation, malwareSignatureScan, metadataExtraction"
        }
      });
      return;
    }

    const result = await input.workerPool.run(body.type, body.payload ?? {});
    sendJson(response, result.ok ? 200 : 500, result);
    return;
  }

  response.setHeader("allow", allowedMethodsForPath(url.pathname));
  sendJson(response, 404, {
    error: {
      message: `No route for ${method} ${url.pathname}`
    }
  });
}

function routeName(request: IncomingMessage, url: URL): string {
  if (url.pathname === "/upload") {
    return "/upload";
  }
  if (url.pathname === "/metrics") {
    return "/metrics";
  }
  if (url.pathname === "/health") {
    return "/health";
  }
  if (/^\/uploads\/[^/]+$/.test(url.pathname)) {
    return "/uploads/:uploadId";
  }
  if (url.pathname === "/workers/jobs") {
    return "/workers/jobs";
  }
  return `${request.method ?? "GET"} ${url.pathname}`;
}

function allowedMethodsForPath(pathname: string): string {
  if (pathname === "/upload") {
    return "POST";
  }
  if (pathname === "/metrics" || pathname === "/health") {
    return "GET";
  }
  if (/^\/uploads\/[^/]+$/.test(pathname)) {
    return "GET, DELETE";
  }
  if (pathname === "/workers/jobs") {
    return "POST";
  }
  return "GET, POST, DELETE";
}

function isWorkerJobType(value: unknown): value is WorkerJobType {
  return (
    value === "compressionBenchmark" ||
    value === "checksumValidation" ||
    value === "malwareSignatureScan" ||
    value === "metadataExtraction"
  );
}
