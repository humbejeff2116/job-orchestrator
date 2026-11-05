// # The execution code loaded inside individual threads
const { parentPort } = require("worker_threads");

// Listen for incoming jobs pushed from the Main Thread
parentPort.on("message", (job: any) => {
  const { jobId, taskType, data } = job;

  try {
    let result;

    // Simulate your CPU-intensive computation
    if (taskType === "COMPUTE_HASH") {
      result = simulateHeavyComputation(data.complexity);
    } else {
      throw new Error(`Unknown task type: ${taskType}`);
    }

    // Send back successful outcome
    parentPort.postMessage({
      jobId,
      status: "COMPLETED",
      result,
    });
  } catch (error: any) {
    // Send back isolated error context
    parentPort.postMessage({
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
