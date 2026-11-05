// # Orchestrates thread pooling, scheduling, and states
const { Worker } = require("worker_threads");
const path = require("path");

class WorkerPool {
  poolSize: number;
  workers: any[];
  freeWorkers: any[];
  queue: any[];

  constructor(poolSize: number) {
    this.poolSize = poolSize;
    this.workers = []; // Array of Worker instances
    this.freeWorkers = []; // Array of currently available Worker instances
    this.queue = []; // FIFO Queue backlog for pending jobs

    this.init();
  }

  init() {
    const workerScriptPath = path.join(import.meta.dirname, "worker-runtime.js");

    for (let i = 0; i < this.poolSize; i++) {
      const worker = new Worker(workerScriptPath);

      // Keep track of our global thread resources
      this.workers.push(worker);
      this.freeWorkers.push(worker);

      // Wire up the IPC return loop
      worker.on("message", (message: any) =>
        this.handleWorkerResponse(worker, message),
      );

      worker.on("error", (err: any) => {
        console.error(`Thread crashed radically:`, err);
        this.replaceWorker(worker);
      });
    }
    console.log(
      `Successfully provisioned static pool with ${this.poolSize} workers.`,
    );
  }

  runTask(job: any, callback: any) {
    // If no workers are free, buffer the execution request in memory
    if (this.freeWorkers.length === 0) {
      this.queue.push({ job, callback });
      return;
    }

    const worker = this.freeWorkers.pop();
    worker.activeCallback = callback; // Map response handler directly onto worker instance
    worker.postMessage(job);
  }

  handleWorkerResponse(worker: any, message: any) {
    const callback = worker.activeCallback;
    worker.activeCallback = null;

    // Trigger task cleanup callback
    if (callback) callback(message);

    // Reclaim thread resource
    this.freeWorkers.push(worker);

    // Pull from pipeline if backlog queue exists
    if (this.queue.length > 0) {
      const nextTask = this.queue.shift();
      this.runTask(nextTask.job, nextTask.callback);
    }
  }

  replaceWorker(deadWorker: any) {
    // Remove dead thread references and spawn a fresh replacement worker safely...
  }
}

module.exports = WorkerPool;
