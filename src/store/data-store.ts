// # In-memory or append-only log tracking job states
import fs from "node:fs";
import path from "node:path";
import readline from "node:readline";

class DataStore {
  logPath: string;
  writeStream: fs.WriteStream;
  state: Map<string, any>; // In-memory cache for quick lookups

  constructor() {
    this.logPath = path.join(import.meta.dirname, "../../jobs.log");
    this.state = new Map(); // Fast, in-memory lookup map for current states

    // Create a write stream in 'append' mode (a flags tells Node to append)
    this.writeStream = fs.createWriteStream(this.logPath, {
      flags: "a",
      encoding: "utf8",
    });
  }

  // Hydrate memory from disk sequentially on startup
  async init() {
    if (!fs.existsSync(this.logPath)) {
      return; // No history to load
    }

    const fileStream = fs.createReadStream(this.logPath, { encoding: "utf8" });

    // Use the readline module to stream the file line by line
    const rl = readline.createInterface({
      input: fileStream,
      crlfDelay: Infinity,
    });

    for await (const line of rl) {
      if (!line.trim()) continue;
      try {
        const event = JSON.parse(line);
        // The last event appended for a jobId wins and represents its current status
        this.state.set(event.jobId, {
          jobId: event.jobId,
          status: event.status,
          taskType: event.taskType,
          result: event.result || null,
          error: event.error || null,
          timestamp: event.timestamp,
        });
      } catch (err) {
        console.error("Failed to parse log line during hydration:", err);
      }
    }
    console.log(
      `[DataStore] Initialized. Rehydrated ${this.state.size} jobs from disk log.`,
    );
  }

  // Save a state transition asynchronously using Streams
  saveEvent(jobId: string, status: string, extraFields = {}) {
    const event = {
      jobId,
      status,
      timestamp: new Date().toISOString(),
      ...extraFields,
    };

    // Update in-memory cache instantly
    const dynamicRecord = this.state.get(jobId) || {};
    this.state.set(jobId, { ...dynamicRecord, ...event });

    // Append to file via the stream. \n ensures it is a clean append-only row.
    const logLine = JSON.stringify(event) + "\n";

    // This is non-blocking and memory-managed by Node's internal buffer handling
    this.writeStream.write(logLine);
  }

  getJob(jobId: string) {
    return this.state.get(jobId) || null;
  }

  getAllJobs() {
    return Array.from(this.state.values());
  }

  // Gracefully drain and close the write stream on shutdown
  close() {
    return new Promise<void>((resolve) => {
      this.writeStream.end(() => {
        console.log(
          "[DataStore] Append-only stream drained and closed safely.",
        );
        resolve();
      });
    });
  }
}

export default DataStore;
