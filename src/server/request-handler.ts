// # Buffer aggregation & request router logic
import URL from "node:url";
import DataStore from "../store/data-store.ts";
import WorkerPool from "../pool/worker-pool.ts";

class RequestHandler {
  pool: WorkerPool;
  store: DataStore;
  constructor(workerPool: WorkerPool, dataStore: DataStore) {
    this.pool = workerPool;
    this.store = dataStore;
  }

  // The main entry mechanism wired into the native http.createServer hook
  handle(req: any, res: any) {
    const parsedUrl = URL.parse(req.url, true);
    const pathname = parsedUrl.pathname;
    const method = req.method;

    // Set universal JSON response headers
    res.setHeader("Content-Type", "application/json");

    // ROUTE 1: POST /jobs - Ingest a new resource-heavy task
    if (pathname === "/jobs" && method === "POST") {
      this.collectBody(req, res, (body: any) => {
        const { taskType, complexity } = body;

        if (!taskType || !complexity) {
          res.statusCode = 400;
          return res.end(
            JSON.stringify({
              error: "Missing required parameters: taskType, complexity",
            }),
          );
        }

        const jobId = `job_${Date.now()}_${Math.random().toString(36).substring(2, 7)}`;

        // Phase 1 Ingestion: Mark as PENDING instantly in storage
        this.store.saveEvent(jobId, "PENDING", {
          taskType,
          data: { complexity },
        });

        // Phase 2 Scheduling: Hand off to the Pool Manager asynchronously
        this.pool.runTask(
          { jobId, taskType, data: { complexity } },
          (workerResult: any) => {
            // This executes in the background when the worker thread completes.
            console.log(
              `[HTTP Handler] Background execution completed for ${jobId}: ${workerResult.status}`,
            );
          },
        );

        // Phase 1 instant response: Return 202 Accepted immediately
        res.statusCode = 202;
        return res.end(
          JSON.stringify({
            message: "Job accepted and queued successfully.",
            jobId,
            status: "PENDING",
          }),
        );
      });
      return;
    }

    // ROUTE 2: GET /jobs/:id - Query the live status of a single job
    if (pathname && pathname.startsWith("/jobs/") && method === "GET") {
      const jobId = pathname.split("/")[2];
      const job = this.store.getJob(jobId);

      if (!job) {
        res.statusCode = 404;
        return res.end(
          JSON.stringify({ error: `Job with ID ${jobId} not found` }),
        );
      }

      res.statusCode = 200;
      return res.end(JSON.stringify(job));
    }

    // ROUTE 3: GET /jobs - List all historical/current jobs
    if (pathname === "/jobs" && method === "GET") {
      res.statusCode = 200;
      return res.end(JSON.stringify(this.store.getAllJobs()));
    }

    // ROUTE 4: GET /health - Basic health check to prove the main loop never blocks
    if (pathname === "/health" && method === "GET") {
      res.statusCode = 200;
      return res.end(
        JSON.stringify({ status: "HEALTHY", timestamp: new Date() }),
      );
    }

    // FALLBACK: 404 Not Found
    res.statusCode = 404;
    return res.end(
      JSON.stringify({
        error: "Route endpoint or method variant not discovered.",
      }),
    );
  }

  // Pure streaming utility to collect incoming data fragments efficiently
  collectBody(req: any, res: any, callback: Function) {
    let bodyData = "";

    req.on("data", (chunk: string) => {
      bodyData += chunk;

      // Basic security check: Protect against memory-exhaustion payloads (Max 1MB)
      if (bodyData.length > 1e6) {
        req.destroy();
        res.statusCode = 413;
        res.end(
          JSON.stringify({
            error: "Payload size exceeded systemic memory constraints.",
          }),
        );
      }
    });

    req.on("end", () => {
      try {
        const parsedBody = bodyData ? JSON.parse(bodyData) : {};
        callback(parsedBody);
      } catch (err) {
        res.statusCode = 400;
        res.end(
          JSON.stringify({
            error: "Invalid JSON request structure payload parsing failed.",
          }),
        );
      }
    });
  }
}

export default RequestHandler;
