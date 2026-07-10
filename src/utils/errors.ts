export class HttpError extends Error {
  constructor(
    public readonly statusCode: number,
    message: string,
    public readonly code = "HTTP_ERROR"
  ) {
    super(message);
    this.name = "HttpError";
  }
}

export function statusCodeForError(error: unknown): number {
  if (error instanceof HttpError) {
    return error.statusCode;
  }

  const maybeNodeError = error as { code?: string; name?: string } | undefined;
  if (maybeNodeError?.name === "AbortError" || maybeNodeError?.code === "ABORT_ERR") {
    return 499;
  }

  return 500;
}

export function errorMessage(error: unknown): string {
  if (error instanceof Error) {
    return error.message;
  }

  return String(error);
}
