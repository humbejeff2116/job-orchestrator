import net from "node:net";
import readline from "node:readline";

const client = net.createConnection({ port: 4000 }, () => {
  // Clear the terminal screen entirely and move cursor to home position when starting
  console.clear();
});

// Use readline to easily stream incoming raw TCP chunks line-by-line
const rl = readline.createInterface({
  input: client,
  crlfDelay: Infinity,
});

rl.on("line", (line) => {
  if (!line.trim()) return;

  try {
    const stats = JSON.parse(line);
    renderDashboard(stats);
  } catch (err) {
    // Ignore malformed chunks
  }
});

client.on("end", () => {
  console.log("\n[Dashboard] Connection closed by the metrics host server.");
  process.exit(0);
});

client.on("error", (err) => {
  console.clear();
  console.log("❌ Could not connect to Job Orchestrator Metrics Server.");
  console.log(
    'Ensure the main application is running via "node src/main.js" first.',
  );
  process.exit(1);
});

function renderDashboard(stats: {
  timestamp: string;
  memory: NodeJS.MemoryUsage;
  totalWorkers: number;
  freeWorkers: number;
  busyWorkers: number;
  backlogQueueSize: number;
  totalJobsLogged: number;
}) {
  // Move cursor back to row 0, column 0 of the terminal window instead of scrolling down
  readline.cursorTo(process.stdout, 0, 0);
  readline.clearScreenDown(process.stdout);

  const memMb = (stats.memory.heapUsed / 1024 / 1024).toFixed(2);
  const memRss = (stats.memory.rss / 1024 / 1024).toFixed(2);

  // Generate visual text interface mapping out current engine allocation blocks
  const output = `
====================================================================
 🚀 NATIVE NODE.JS JOB ORCHESTRATOR - REAL-TIME LIVE MONITOR
====================================================================
 🕒 Local Server Timestamp : ${stats.timestamp}
 📦 Registered Storage Logs: ${stats.totalJobsLogged} jobs recorded
--------------------------------------------------------------------
 💻 RUNTIME MEMORY ALLOCATION (V8 Heap Space)
  -> Active Heap Memory    : [ ${memMb} MB ]
  -> Total Resident Set    : [ ${memRss} MB ]
--------------------------------------------------------------------
 🧵 CPU CORE WORKER POOL ALLOCATION MATRIX
  -> Total Workers Spawned : ${stats.totalWorkers}
  -> 🟢 Idle Workers       : ${stats.freeWorkers}
  -> 🔴 Busy Executing     : ${stats.busyWorkers}
  
  ⚠️  Backlog RAM Queue Size: [ ${stats.backlogQueueSize} jobs pending ]
====================================================================
 [ Status: RUNNING | Press CTRL+C to close monitoring engine ]
`;

  process.stdout.write(output);
}
