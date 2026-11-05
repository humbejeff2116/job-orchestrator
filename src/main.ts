// # App entry point (initializes store, pool, and server)

const WorkerPool = require("./pool/worker-pool");
const os = require("os");

// Size pool dynamically based on available physical CPU capacity
const cpuCount = os.cpus().length;
const pool = new WorkerPool(Math.max(1, cpuCount - 1));

// Simulate 5 immediate heavy concurrent incoming jobs
for (let i = 1; i <= 5; i++) {
  console.log(`Scheduling Job #${i}...`);

  pool.runTask(
    {
      jobId: `job_${i}`,
      taskType: "COMPUTE_HASH",
      data: { complexity: 10 },
    },
    (response: any) => {
      console.log(
        `Execution Complete for ${response.jobId}: Status is [${response.status}], Output:`,
        response.result || response.error,
      );
    },
  );
}
