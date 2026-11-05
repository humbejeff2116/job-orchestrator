import os from "node:os";
import DataStore from "./store/data-store.ts";
import WorkerPool from "./pool/worker-pool.ts";

async function bootstrap() {
  // 1. Fire up Storage Engine and rehydrate any existing memory states from disk log
  const dataStore = new DataStore();
  await dataStore.init();

  // 2. Initialize our CPU Core scaled Worker Pool passing our datastore reference
  const cpuCount = os.cpus().length;
  const workerPool = new WorkerPool(Math.max(1, cpuCount - 1), dataStore);

  console.log("\n--- Initializing New Task Execution Pipeline ---");

  const jobId = `job_${Date.now()}`;

  // A. Save initial ingestion footprint to storage log
  dataStore.saveEvent(jobId, "PENDING", { taskType: "COMPUTE_HASH" });
  console.log(`[Main] Ingested task: ${jobId} -> Logged as PENDING.`);

  // B. Pass job definitions directly into pool manager
  workerPool.runTask(
    {
      jobId,
      taskType: "COMPUTE_HASH",
      data: { complexity: 15 },
    },
    (finalResponse) => {
      console.log(
        `\n[Pipeline Complete] Job Execution Callback Result for ${finalResponse.jobId}:`,
      );
      console.log(` -> Status reported: ${finalResponse.status}`);
      console.log(
        ` -> Verified state cached inside DataStore memory map:`,
        dataStore.getJob(jobId),
      );

      // Safe systematic teardown
      cleanup(workerPool, dataStore);
    },
  );
}

async function cleanup(pool: WorkerPool, store: DataStore) {
  console.log("\n--- Initiating Systematic Shutdown Hooks ---");
  await pool.shutdown();
  await store.close();
  console.log("[Main] Pipeline safely offline.");
}

bootstrap();
