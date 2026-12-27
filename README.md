# 🚀 Pure Node.js Asynchronous Job Orchestrator

A zero-dependency, production-grade background task queue and job orchestrator built entirely using native Node.js core modules (`worker_threads`, `http`, `stream`, `readline`, and `net`). 

Designed to demonstrate low-level Node.js runtime engineering, this system isolates CPU-intensive workloads away from the main Event Loop, persists state transitions via non-blocking append-only streams, and broadcasts real-time V8 telemetry over raw TCP sockets.

---

## 🏗️ System Architecture

```text
       [ Client / Load Tester ]
                  │
                  ▼ (HTTP POST /jobs - 202 Accepted)
      ┌────────────────────────┐
      │   Primary Process      │◄─── Main Thread (Non-Blocking Event Loop)
      │  (Native HTTP Router)  │
      └───────────┬────────────┘
                  │
         ┌────────┴────────┐
         ▼                 ▼
┌─────────────────┐ ┌────────────────────────┐
│ Append-Only Log │ │  Static Worker Pool    │
│ (fs/stream AOL) │ │ (FIFO Backlog & IPC)   │
└─────────────────┘ └───────────┬────────────┘
                                │ (postMessage / V8 Isolation)
                      ┌─────────┼─────────┐
                      ▼         ▼         ▼
                    ┌────┐    ┌────┐    ┌────┐
                    │ W1 │    │ W2 │    │ W3 │ ◄── Worker Threads (CPU-Bound)
                    └────┘    └────┘    └────┘
```

### Core Engineering Highlights
* **Zero External Dependencies:** Built without Express, BullMQ, or Socket.io to showcase mastery of native Node.js streams, buffers, and IPC primitives.
* **V8 Isolate Thread Pooling:** Spawns a static pool of `worker_threads` (`os.cpus().length - 1`) to prevent CPU-bound tasks from blocking incoming HTTP traffic.
* **Self-Healing Fault Tolerance:** Intercepts worker `'error'` and `'exit'` events, cleans up dangling references, fails the active job safely, and dynamically provisions replacement threads.
* **Append-Only Log (AOL) Storage:** Uses `fs.createWriteStream` for O(1) non-blocking disk writes and `readline` async iterators to rehydrate state on startup without exceeding V8 heap limits.
* **Real-Time TCP Terminal UI:** Streams live V8 memory metrics (`rss`, `heapUsed`), worker utilization, and backlog queue depth over a raw `net` TCP server to a zero-flicker CLI monitor.
* **Graceful Shutdown Lifecycle:** Traps `SIGINT` and `SIGTERM` signals to close the HTTP gateway, drain pending queues, terminate V8 isolates via `worker.terminate()`, and flush disk write streams cleanly.

---

## 📂 Project Structure

```text
job-orchestrator/
├── src/
│   ├── server/
│   │   ├── http-server.js     # Native HTTP server initialization
│   │   ├── request-handler.js # Streaming body parser (1MB guard) & URL router
│   │   └── dashboard.js       # Raw TCP client & ANSI terminal UI monitor
│   ├── pool/
│   │   ├── worker-pool.js     # Thread pool state machine, FIFO queue & self-healing
│   │   └── worker-runtime.js  # Isolated V8 worker execution context
│   ├── store/
│   │   └── data-store.js      # Append-only log stream writer & startup rehydrator
│   └── main.js                # Application orchestrator & graceful shutdown hooks
├── tests/
│   └── load-test.js           # Concurrent HTTP load generator using native http & hrtime
└── jobs.log                   # Auto-generated append-only persistence log
```

---

## ⚡ Quick Start & Local Testing

**Prerequisites:** Node.js v18+ (No `npm install` required).

### 1. Start the Orchestrator Server
Starts the HTTP API on port `3000` and the TCP Metrics Server on port `4000`:
```bash
node src/main.js
```

### 2. Launch the Real-Time CLI Dashboard
Open a second terminal window to monitor active worker threads, V8 heap memory, and queue backpressure live:
```bash
node src/server/dashboard.js
```

### 3. Run the Concurrent Load Test
Open a third terminal window to burst the API with 24 CPU-heavy jobs in concurrent batches:
```bash
node tests/load-test.js
```

---

## 🔌 API Endpoints

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/jobs` | Ingests a job (`{ "taskType": "COMPUTE_HASH", "complexity": 12 }`), persists `PENDING` state, and returns `202 Accepted` immediately. |
| `GET` | `/jobs/:id` | Retrieves the current execution status (`PENDING`, `PROCESSING`, `COMPLETED`, `FAILED`) and result from the in-memory state map. |
| `GET` | `/jobs` | Lists all rehydrated and active jobs tracked by the orchestrator. |
| `GET` | `/health` | Verifies main Event Loop responsiveness even while all worker threads are saturated at 100% CPU. |

---

## 🧠 Key Trade-Offs & Design Decisions

* **`worker_threads` over `child_process`:** Workers share the parent process memory space and boot significantly faster than full OS sub-processes, avoiding ~30MB+ of per-process runtime overhead.
* **Static Pool + FIFO Queue:** Spawning unbounded threads on traffic spikes causes severe OS context-switching overhead. Capping threads to available physical cores and buffering overflow in a FIFO queue keeps CPU throughput optimal.
* **Streaming Payload Guards:** The custom HTTP parser enforces a strict `1MB` (`1e6` bytes) stream cutoff, immediately calling `req.destroy()` on oversized payloads to prevent memory-exhaustion vulnerabilities.
