import { strict as assert } from "node:assert";
import test from "node:test";
import { createMetricsRegistry } from "../src/metrics/metrics.js";
import { WorkerPool } from "../src/workers/index.js";

test("WorkerPool runs checksum validation off the main thread", async () => {
  const registry = createMetricsRegistry();
  const pool = new WorkerPool(1, registry);

  try {
    const result = await pool.run("checksumValidation", {
      data: "hello",
      expectedSha256: "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"
    });

    assert.equal(result.ok, true);
    assert.deepEqual((result.result as { matches: boolean }).matches, true);
    assert.match(registry.renderPrometheus(), /byteflow_worker_jobs_total\{status="success",type="checksumValidation"\} 1/);
  } finally {
    await pool.close();
  }
});
