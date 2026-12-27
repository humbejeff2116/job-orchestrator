import os from "node:os";
import { loadEnvFile } from "node:process";
import net from "node:net";
import DataStore from "./store/data-store.ts";
import WorkerPool from "./pool/worker-pool.ts";
import RequestHandler from "./server/request-handler.ts";
import { startServer } from "./server/http-server.ts";

loadEnvFile();

async function main() {
  console.log("=== Launching Native Node.js Job Orchestrator ===");

  // 1. Core Data Storage Core hydration
  const dataStore = new DataStore();
  await dataStore.init();

  // 2. High-Performance Worker Thread allocation
  const cpuCount = os.cpus().length;
  const workerPool = new WorkerPool(Math.max(1, cpuCount - 1), dataStore);

  // 3. Instantiate Native Routing Layer
  const requestHandler = new RequestHandler(workerPool, dataStore);

  // 4. Start HTTP Web Gateway (Listening on Port 3000)
  const server = startServer(
    process.env.PORT ? parseInt(process.env.PORT) : 3000,
    requestHandler,
  );

  // 5. Wire up clean, unified shutdown protocols
  const shutdown = async (signal: string) => {
    console.log(
      `\n[Process] Received ${signal}. Initializing graceful shutdown sequence...`,
    );

    server.close(() => {
      console.log(
        "[HTTP Server] Gateway closed. No longer accepting fresh connections.",
      );
    });

    await workerPool.shutdown();
    await dataStore.close();

    console.log("[Process] All resources successfully drained. Exiting clean.");
    process.exit(0);
  };

  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));

  // 6. Start Metrics Streaming Server (Listening on Port 4000)
  // Create a raw TCP socket server for streaming metrics
  const metricsServer = net.createServer((socket) => {
    console.log("[Metrics] Dashboard connected.");

    // Set up an interval to broadcast internal engine states every 500ms
    const interval = setInterval(() => {
      if (socket.destroyed) return;

      const stats = {
        timestamp: new Date().toISOString(),
        memory: process.memoryUsage(),
        totalWorkers: workerPool.workers.length,
        freeWorkers: workerPool.freeWorkers.length,
        busyWorkers: workerPool.workers.length - workerPool.freeWorkers.length,
        backlogQueueSize: workerPool.queue.length,
        totalJobsLogged: dataStore.state.size,
      };

      // Send across the socket wire as a JSON string terminated by a newline
      socket.write(JSON.stringify(stats) + "\n");
    }, 500);

    socket.on("close", () => {
      clearInterval(interval);
      console.log("[Metrics] Dashboard disconnected.");
    });

    socket.on("error", () => clearInterval(interval));
  });

  metricsServer.listen(4000, () => {
    console.log(
      "[Metrics Server] Live dashboard data stream operational on port 4000",
    );
  });

  // Update your existing shutdown function inside main.js to close this server too:
  // metricsServer.close();
}

main().catch((err) => {
  console.error("Fatal bootstrapping collapse:", err);
  process.exit(1);
});

