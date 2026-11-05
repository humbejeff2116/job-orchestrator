// # Orchestrates thread pooling, scheduling, and states
import { Worker } from "node:worker_threads";
import path from "node:path";
import type { JobMessage } from "./worker-runtime.ts";

type PooledWorker = Worker & {
  activeCallback?: ((message: any) => void) | null;
};

class WorkerPool {
  poolSize: number;
  workers: PooledWorker[];
  freeWorkers: PooledWorker[];
  queue: any[];
  isShuttingDown: boolean;
  workerScriptPath: string;

  constructor(poolSize: number) {
    this.poolSize = poolSize;
    this.workers = []; // Array of Worker instances
    this.freeWorkers = []; // Array of currently available Worker instances
    this.queue = []; // FIFO Queue backlog for pending jobs
    this.isShuttingDown = false; // Flag to prevent accepting new work during a shutdown
    this.workerScriptPath = ""; // Path to the worker script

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

    // Wire up normal message passing loop
    worker.on("message", (message: any) =>
      this.handleWorkerResponse(worker, message),
    );

    // Critical Fault Tolerance: Handle unexpected thread execution crashes
    worker.on("error", (err: Error) => {
      console.error(
        `[Worker Pool Error] Worker thread ${worker.threadId} crashed:`,
        err,
      );
      // activeCallback is saved directly onto the worker object during runTask
      if (worker.activeCallback) {
        worker.activeCallback({
          status: "FAILED",
          error: `Worker crashed abruptly during computation: ${err.message}`,
        });
      }
    });

    // Critical Fault Tolerance: Handle unexpected thread exits (e.g. process.exit() or OOM)
    worker.on("exit", (exitCode) => {
      if (exitCode !== 0) {
        console.error(
          `[Worker Pool Exit] Worker thread ${worker.threadId} exited abnormally with code ${exitCode}`,
        );
      } else {
        console.log(
          `[Worker Pool Exit] Worker thread ${worker.threadId} shut down cleanly.`,
        );
      }

      // Clean up references and revive the thread pool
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
    worker.postMessage(job);
  }

  handleWorkerResponse(worker: PooledWorker, message: any) {
    const callback = worker.activeCallback;
    worker.activeCallback = null;

    if (callback) callback(message);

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

    // Clear out any backlogged jobs that never started
    while (this.queue.length > 0) {
      const { callback } = this.queue.shift();
      callback({
        status: "FAILED",
        error: "Server shutting down. Job cancelled.",
      });
    }

    // Terminate all underlying V8 isolate instances concurrently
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
