// # App entry point (initializes store, pool, and server)

import WorkerPool from "./pool/worker-pool.ts";
import os from "node:os";
import DataStore from "./store/data-store.ts";

// Size pool dynamically based on available physical CPU capacity
// const cpuCount = os.cpus().length;
// const pool = new WorkerPool(Math.max(1, cpuCount - 1));

// // Simulate 5 immediate heavy concurrent incoming jobs
// // for (let i = 1; i <= 5; i++) {
// //   console.log(`Scheduling Job #${i}...`);

// //   pool.runTask(
// //     {
// //       jobId: `job_${i}`,
// //       taskType: "COMPUTE_HASH",
// //       data: { complexity: 10 },
// //     },
// //     (response: any) => {
// //       console.log(
// //         `Execution Complete for ${response.jobId}: Status is [${response.status}], Output:`,
// //         response.result || response.error,
// //       );
// //     },
// //   );
// // }














// // const WorkerPool = require("./pool/worker-pool");
// // const os = require("os");

// // const cpuCount = os.cpus().length;
// // const pool = new WorkerPool(Math.max(1, cpuCount - 1));

// // Schedule normal task
// pool.runTask(
//   { jobId: "job_normal", taskType: "COMPUTE_HASH", data: { complexity: 2 } },
//   (res) => {
//     console.log(`[Client Response] ${res.jobId} -> Status: ${res.status}`);
//   },
// );

// // CRASH SIMULATION: Let's create an unstable worker task that triggers a crash
// // To do this naturally, we run a special task where we force-exit the worker in our test environment
// // Or we can manipulate a thread reference directly here to simulate an internal error:
// setTimeout(() => {
//   console.log("\n--- Simulating Unexpected Crash on Worker 0 ---");
//   const victimWorker = pool.workers[0];

//   // We attach a dummy callback to simulate a task running on it when it dies
//   victimWorker.activeCallback = (res) =>
//     console.log(
//       `[Client Emergency Callback] Saved from crash! Details: ${res.error}`,
//     );

//   // Emit a fatal error event to trigger the self-healing cycle
//   victimWorker.emit("error", new Error("Out of Memory Exception simulated."));
//   victimWorker.terminate(); // Kill the actual underlying thread OS handle
// }, 1000);

// GRACEFUL SHUTDOWN SIMULATION: Catch OS Signals cleanly
// process.on("SIGINT", async () => {
//   await pool.shutdown();
//   process.exit(0);
// });

// console.log("Press CTRL+C to test a Graceful Shutdown sequence anytime.");



async function testDrive() {
  const store = new DataStore();

  // 1. Boot up and read history
  await store.init();

  console.log("\n--- Current Active Jobs in Database Cache ---");
  console.log(store.getAllJobs());

  // 2. Simulate incoming network payload state mutations
  console.log("\n--- Recording New Job Cycles ---");
  const sampleJobId = `job_${Date.now()}`;

  console.log(`Step A: Client pushes job -> Setting ${sampleJobId} to PENDING`);
  store.saveEvent(sampleJobId, "PENDING", { taskType: "COMPUTE_HASH" });

  setTimeout(() => {
    console.log(
      `Step B: Worker locks thread -> Setting ${sampleJobId} to PROCESSING`,
    );
    store.saveEvent(sampleJobId, "PROCESSING");
  }, 1000);

  setTimeout(async () => {
    console.log(
      `Step C: Worker finishes -> Setting ${sampleJobId} to COMPLETED`,
    );
    store.saveEvent(sampleJobId, "COMPLETED", { result: 420.69 });

    // Close the store streams cleanly
    await store.close();
    console.log(
      "\nExecution ended. Run this script again to see this job get rehydrated from disk instantly!",
    );
  }, 2000);
}

testDrive();


