// # The execution code loaded inside individual threads
import { parentPort } from "node:worker_threads";

export type JobMessage = {
  jobId: string;
  taskType: string;
  data: any;
};

// Listen for incoming jobs pushed from the Main Thread
if (!parentPort) {
  throw new Error("Worker runtime must be run inside a worker thread");
}

const workerPort = parentPort;

workerPort.on("message", (job: JobMessage) => {
  const { jobId, taskType, data } = job;

  try {
    let result;

    // Simulate your CPU-intensive computation
    // if (taskType === "COMPUTE_HASH") {
    //   result = simulateHeavyComputation(data.complexity);
    // } else {
    //   throw new Error(`Unknown task type: ${taskType}`);
    // }

    switch (taskType) {
      case "COMPUTE_HASH":
        result = simulateHeavyComputation(data.complexity);
        break;

      default:
        throw new Error(`Unknown task type: ${taskType}`);
    }

    // Send back successful outcome
    workerPort.postMessage({
      jobId,
      status: "COMPLETED",
      result,
    });
  } catch (error: any) {
    // Send back isolated error context
    workerPort.postMessage({
      jobId,
      status: "FAILED",
      error: error.message,
    });
  }
});

// A dummy heavy task that would completely lock up a standard Express event loop
function simulateHeavyComputation(complexity: number) {
  const iterations = complexity * 100_000_000;
  let sum = 0;
  for (let i = 0; i < iterations; i++) {
    sum += Math.sqrt(i);
  }
  return sum;
}
