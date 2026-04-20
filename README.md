# Raft Consensus Algorithm Simulator

This project is a high-performance, containerized visualization of the **Raft Consensus Algorithm**. It demonstrates how distributed systems achieve consensus, elect leaders, and replicate state (logs) securely across multiple isolated nodes, even in the face of network partitions or node failures.

## 🏗️ Architecture Overview

The system is built on a modern, asynchronous tech stack designed to simulate real-world distributed architectures:

1. **Distributed Nodes**: The cluster consists of 3 independent nodes running in completely isolated Docker containers.
2. **Network Communication (gRPC)**: Inter-node communication (such as Leader Elections and Log Replication Heartbeats) is handled by high-speed **gRPC** via the `grpc.aio` library.
3. **Event Loop (asyncio)**: Each node's state machine runs on an asynchronous event loop, allowing it to handle network timeouts, listen for incoming RPCs, and push frontend updates simultaneously without deadlocking.
4. **Real-time Dashboard (FastAPI & WebSockets)**: Each node exposes a REST API and a bidirectional WebSocket connection. The frontend connects to these WebSockets to display live state changes without refreshing the page.

---

## 📂 Codebase Structure & File Descriptions

### Core Backend Logic
* **`state_machine.py`**
  * **What it does:** This is the heart of the Raft logic. It defines the `RaftNode` class, managing the node's state (`FOLLOWER`, `CANDIDATE`, `LEADER`), current term, and replicated log entries.
  * **Key Features:** It handles the randomized election timeouts, vote counting, log matching, and triggering heartbeats.
* **`grpc_client.py`**
  * **What it does:** Contains the `RaftGrpcClient`. This is how a node *sends* messages (like `RequestVote` or `AppendEntries`) over the network to other nodes.
* **`grpc_server.py`**
  * **What it does:** Contains the `RaftGrpcServer`. This is how a node *receives* and processes incoming gRPC messages from other nodes. It acts as the gateway to the `state_machine`.
* **`raft.proto`**
  * **What it does:** The Protocol Buffer definition file. It strictly defines the data structures (Term, Log Index, Candidate ID) sent over the network between nodes.
* **`raft_pb2.py` / `raft_pb2_grpc.py`**
  * **What it does:** Auto-generated files created by the gRPC compiler based on `raft.proto`.

### Web API & Dashboard
* **`fastapi_app.py`**
  * **What it does:** Initializes the Python `uvicorn` web server. It bridges the gap between the internal Raft state machine and the external world. It provides the WebSocket endpoints (`/ws`) that stream the node's live state to the dashboard.
* **`dashboard/index.html` & `dashboard/style.css`**
  * **What it does:** The frontend user interface. It renders the modern Glassmorphism design, displaying node status cards, the control panel, and the real-time replicated log viewers.
* **`dashboard/script.js`**
  * **What it does:** Connects to the WebSockets of all 3 nodes simultaneously. It processes incoming JSON state updates and dynamically updates the DOM elements, Network Topology diagram, and Event Feed.

### Deployment
* **`docker-compose.yml`**
  * **What it does:** Orchestrates the multi-container environment. It defines the 3 isolated backend nodes (`raft-node1`, `raft-node2`, `raft-node3`) and the Nginx frontend server, linking them together on a virtual `raft-network`.
* **`Dockerfile` & `nginx.conf`**
  * **What it does:** Defines how the Python environment is built (installing dependencies like `fastapi` and `grpcio`) and how Nginx serves the static dashboard files.

---

## 🚀 How to Run

Ensure you have Docker and Docker Compose installed.

1. Open your terminal in the project directory.
2. Build and start the cluster:
   ```bash
   docker-compose up --build
   ```
3. Open your browser and navigate to: **`http://localhost:8080`**

### Using the Simulator
* **Observe Elections:** When the cluster starts, the nodes will time out and elect a Leader. The leader will begin sending heartbeats (preventing further elections).
* **Replicate Logs:** Type a command (e.g., `x=10`) into the Control Panel and click "+ Add Entry". Watch as the Leader receives it and replicates it to the Followers' log tables.
* **Simulate Failure:** Click "Kill Node X" on the current Leader. The remaining nodes will recognize the timeout, promote themselves to Candidates, and successfully elect a new leader.
