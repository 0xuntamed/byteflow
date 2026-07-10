declare module "@aws-sdk/client-s3" {
  export class S3Client {
    constructor(config: Record<string, unknown>);
  }
}

declare module "@aws-sdk/lib-storage" {
  export class Upload {
    constructor(options: Record<string, unknown>);
    done(): Promise<unknown>;
  }
}
