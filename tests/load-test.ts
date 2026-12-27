// # Script to blast the system with heavy operations
import http from "http";

const CONFIG = {
  host: "localhost",
  port: 3000,
  path: "/jobs",
  totalRequests: 24, // Total jobs to submit
  concurrencyLimit: 8, // How many requests to fire simultaneously in batches
  jobComplexity: 12, // CPU workload intensity for worker threads
};

function sendJobRequest(index: number): Promise<{
  index: number;
  statusCode: number;
  durationMs: string;
  success: boolean;
  error?: string;
}> {
  return new Promise((resolve) => {
    const payload = JSON.stringify({
      taskType: "COMPUTE_HASH",
      complexity: CONFIG.jobComplexity,
    });

    const options = {
      hostname: CONFIG.host,
      port: CONFIG.port,
      path: CONFIG.path,
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Content-Length": Buffer.byteLength(payload),
      },
    };

    const startTime = process.hrtime.bigint();

    const req = http.request(options, (res) => {
      let data = "";
      res.on("data", (chunk) => {
        data += chunk;
      });

      res.on("end", () => {
        const endTime = process.hrtime.bigint();
        // Convert nanoseconds to milliseconds
        const durationMs = Number(endTime - startTime) / 1_000_000;

        resolve({
          index,
          statusCode: res.statusCode || 0,
          durationMs: durationMs.toFixed(2),
          success: res.statusCode === 202,
        });
      });
    });

    req.on("error", (err) => {
      resolve({
        index,
        statusCode: 500,
        durationMs: "0",
        success: false,
        error: err.message,
      });
    });

    // Stream the payload out and finish the client request
    req.write(payload);
    req.end();
  });
}

async function runLoadTest() {
  console.log("====================================================");
  console.log(" 🔥 STARTING PURE NODE.JS API LOAD TESTER");
  console.log(
    ` Target Endpoint: http://${CONFIG.host}:${CONFIG.port}${CONFIG.path}`,
  );
  console.log(` Total Jobs to Submit: ${CONFIG.totalRequests}`);
  console.log(` Concurrency Batch Size: ${CONFIG.concurrencyLimit}`);
  console.log("====================================================\n");

  const allResults = [];
  const globalStart = process.hrtime.bigint();

  // Run requests in structured batches to maintain the target concurrency limit
  for (let i = 0; i < CONFIG.totalRequests; i += CONFIG.concurrencyLimit) {
    const batch = [];
    const currentBatchSize = Math.min(
      CONFIG.concurrencyLimit,
      CONFIG.totalRequests - i,
    );

    console.log(
      `🚀 Dispatching concurrency batch (Requests #${i + 1} to #${i + currentBatchSize})...`,
    );

    for (let j = 0; j < currentBatchSize; j++) {
      batch.push(sendJobRequest(i + j + 1));
    }

    // Wait for the entire batch of HTTP submissions to be accepted by the server
    const batchResults = await Promise.all(batch);
    allResults.push(...batchResults);
  }

  const globalEnd = process.hrtime.bigint();
  const totalDurationSec = Number(globalEnd - globalStart) / 1_000_000_000;

  // Process Metrics
  const successfulRequests = allResults.filter((r) => r.success).length;
  const failedRequests = CONFIG.totalRequests - successfulRequests;
  const avgResponseTime =
    allResults.reduce((acc, r) => acc + parseFloat(r.durationMs), 0) /
    CONFIG.totalRequests;

  console.log("\n====================================================");
  console.log(" 📊 LOAD TEST METRICS & PERFORMANCE RESULTS");
  console.log("====================================================");
  console.log(
    ` Total Execution Time     : ${totalDurationSec.toFixed(2)} seconds`,
  );
  console.log(` Successful Ingestions (202): ${successfulRequests}`);
  console.log(` Failed/Rejected Requests : ${failedRequests}`);
  console.log(` Avg HTTP Network Latency : ${avgResponseTime.toFixed(2)} ms`);
  console.log("====================================================\n");

  console.log(
    "💡 Note: The network latency is ultra-low because the main thread",
  );
  console.log(
    "instantly offloads work to the thread pool and responds immediately.",
  );
}

runLoadTest();
