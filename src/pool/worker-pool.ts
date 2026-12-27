// # Orchestrates thread pooling, scheduling, and states
import { Worker } from "node:worker_threads";
import path from "node:path";
import type { JobMessage } from "./worker-runtime.ts";

type PooledWorker = Worker & {
  activeCallback?: ((message: any) => void) | null;
  activeJobId?: string | null;
};

class WorkerPool {
  poolSize: number;
  workers: PooledWorker[];
  freeWorkers: PooledWorker[];
  queue: any[];
  isShuttingDown: boolean;
  workerScriptPath: string;
  store: any; // Reference to the DataStore for logging job states

  constructor(poolSize: number, dataStore: any) {
    this.poolSize = poolSize;
    this.store = dataStore; // Linked Append-Only Log Engine
    this.workers = []; // Operational worker threads
    this.freeWorkers = []; // Idle worker threads
    this.queue = []; // Backlog FIFO queue for pending jobs
    this.isShuttingDown = false;
    this.workerScriptPath = ""; // Will be set in init()

    this.init();
  }

  init() {
    this.workerScriptPath = path.join(import.meta.dirname, "worker-runtime.ts");
    
    for (let i = 0; i < this.poolSize; i++) {
      this.createNewWorker();
    }
    console.log(
      `Successfully provisioned static pool with ${this.poolSize} workers.`,
    );
  }

  createNewWorker() {
    if (this.isShuttingDown) return null;

    const worker = new Worker(this.workerScriptPath) as PooledWorker;

    this.workers.push(worker);
    this.freeWorkers.push(worker);

    // Core execution response listener
    worker.on("message", (message) =>
      this.handleWorkerResponse(worker, message),
    );

    // Critical Fault Tolerance: Uncaught exceptions inside worker isolate threads
    worker.on("error", (err: Error) => {
      console.error(
        `[WorkerPool] Worker thread ${worker.threadId} encountered runtime error:`,
        err,
      );

      if (worker.activeJobId) {
        // Log the catastrophic crash to our append-only file log system
        this.store.saveEvent(worker.activeJobId, "FAILED", {
          error: `Thread isolate crashed: ${err.message}`,
        });
      }

      if (worker.activeCallback) {
        worker.activeCallback({
          status: "FAILED",
          error: err.message,
        });
      }
    });

    // Handle unexpected thread exits (e.g., process.exit() or unexpected aborts)
    worker.on("exit", (exitCode) => {
      if (exitCode !== 0 && worker.activeJobId) {
        // Fallback state mapping if worker exited mid-execution without clean error emit
        const jobState = this.store.getJob(worker.activeJobId);
        if (jobState && jobState.status !== "FAILED") {
          this.store.saveEvent(worker.activeJobId, "FAILED", {
            error: `Worker exited abruptly with system exit code: ${exitCode}`,
          });
        }
      }

      this.replaceWorker(worker);
    });

    return worker;
  }

  runTask(job: JobMessage, callback: (message: any) => void) {
    if (this.isShuttingDown) {
      return callback({ status: "FAILED", error: "Server is shutting down" });
    }

    if (this.freeWorkers.length === 0) {
      this.queue.push({ job, callback });
      return;
    }

    const worker = this.freeWorkers.pop()!;

    worker.activeCallback = callback;
    worker.activeJobId = job.jobId;
    // Mutate state to PROCESSING and instantly stream update chunk to disk log
    this.store.saveEvent(job.jobId, 'PROCESSING');
    
    // Dispatch data block over V8 message port IPC channel
    worker.postMessage(job);
  }

  handleWorkerResponse(worker: PooledWorker, message: any) {
    const callback = worker.activeCallback;
    const jobId = worker.activeJobId;

    // Disengage tracking identifiers from worker
    worker.activeCallback = null;
    worker.activeJobId = null;

    // Stream outcome properties (COMPLETED or FAILED) directly to file layer
    if (message.status === "COMPLETED") {
      this.store.saveEvent(jobId, "COMPLETED", { result: message.result });
    } else {
      this.store.saveEvent(jobId, "FAILED", { error: message.error });
    }

    // Alert the orchestrator initiator
    if (callback) callback(message);

    // Reclamation
    this.freeWorkers.push(worker);

    this.processQueue();
  }

  processQueue() {
    if (this.queue.length > 0 && this.freeWorkers.length > 0) {
      const nextTask = this.queue.shift();
      this.runTask(nextTask.job, nextTask.callback);
    }
  }

  // Dynamic Self-Healing Engine
  replaceWorker(deadWorker: PooledWorker) {
    // If the application is intentionally shutting down, do not replace the worker
    if (this.isShuttingDown) return;

    // 1. Purge all references to the dead worker from your memory tracking arrays
    this.workers = this.workers.filter((w) => w !== deadWorker);
    this.freeWorkers = this.freeWorkers.filter((w) => w !== deadWorker);

    console.log(
      `[Self-Healing] Purged references to worker. Provisioning a fresh thread replacement...`,
    );

    // 2. Spawn a fresh, healthy worker to preserve pool density
    const newWorker = this.createNewWorker();

    // 3. Immediately trigger a queue sweep to see if tasks are backlogged
    if (newWorker) {
      this.processQueue();
    }
  }

  // Graceful Shutdown Engine (for SIGTERM / SIGINT)
  async shutdown() {
    console.log("\n[Shutdown] Initializing graceful termination sequence...");
    this.isShuttingDown = true;

    while (this.queue.length > 0) {
      const { job, callback } = this.queue.shift();
      this.store.saveEvent(job.jobId, "FAILED", {
        error: "Job canceled due to engine termination.",
      });
      callback({ status: "FAILED", error: "Server shutting down." });
    }

    const terminationPromises = this.workers.map((worker) =>
      worker.terminate(),
    );
    await Promise.all(terminationPromises);

    this.workers = [];
    this.freeWorkers = [];
    console.log(
      "[Shutdown] All worker threads successfully disposed of. Cleanup complete.",
    );
  }
}

export default WorkerPool;
