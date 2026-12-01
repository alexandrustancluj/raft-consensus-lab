# Lab 7: Raft Consensus Algorithm in Python (gRPC)

## Overview
This lab introduces the **Raft consensus algorithm** by implementing a simplified, fault-tolerant, distributed key-value store in Python using **gRPC**. Multiple server nodes coordinate to elect a single leader and replicate state changes across a cluster so that all nodes agree on the same key-value data even when individual nodes temporarily fail.

---

## How the Simplified Raft Algorithm Works

Raft decomposes the consensus problem into three main concepts: **Terms**, **Leader Election**, and **Log Replication**.

### 1. Node States and Logical Terms
* **States:** Every node in the cluster is in one of three states at any given time:
  * **Follower (`F`):** Passive state; responds to RPCs from leaders and candidates. All nodes start as followers.
  * **Candidate (`C`):** Active state used to campaign for leadership when a follower suspects the leader has failed.
  * **Leader (`L`):** Handles all client write requests, manages log replication, and sends periodic heartbeats to maintain authority.
* **Terms:** Time is divided into monotonically increasing integers called **terms**. Each term begins with an election. If a node discovers another node with a higher term, it immediately updates its own term and reverts to a Follower.

### 2. Leader Election (`RequestVote` RPC)
1. **Heartbeat Timeout:** Followers expect periodic heartbeats (`AppendEntries` with empty log entries) from the leader. Each follower uses a randomized election timeout (`150ms–300ms`) so nodes do not all time out simultaneously.
2. **Starting an Election:** If a follower receives no heartbeat before its timeout expires, it assumes the leader is dead, increments its `term`, transitions to **Candidate**, votes for itself, and sends `RequestVote` RPCs to all other peers.
3. **Voting Rules:** A node grants its vote at most once per term on a first-come, first-served basis, provided the candidate's log is at least as up-to-date as the voter's log.
4. **Winning/Losing:**
   * If the candidate receives votes from a **majority** of nodes (`floor(N / 2) + 1`), it becomes the **Leader** and immediately starts sending heartbeats every `50ms`.
   * If another node claims leadership with a term `>=` the candidate's term, the candidate steps down to **Follower**.
   * If votes split and no majority is reached, the election times out and a new term/election begins.

### 3. Log Replication (`AppendEntries` RPC)
1. **Client Request:** A client sends a write command (e.g., `setval x 10`) to any node. If received by a Follower, the follower forwards the request to the current Leader.
2. **Append Locally:** The Leader appends the command `(term, command, key, value)` to its local `log`.
3. **Replicate to Followers:** On the next heartbeat cycle, the Leader sends `AppendEntries` RPCs containing the new entry along with the index and term of the immediately preceding entry (`prev_log_index`, `prev_log_term`).
4. **Consistency Check:** Followers verify that their log matches `prev_log_index` and `prev_log_term`. If it matches, they append the entry and reply `True`; otherwise, they reply `False` and the Leader decrements `nextIndex` to retry earlier entries.
5. **Commit & Apply:** Once a majority of nodes have replicated the entry (`matchIndex`), the Leader advances its `commitIndex` and applies the change to its local key-value `database` dictionary. Followers learn of the new `commitIndex` in subsequent heartbeats and apply the entry to their own state machines.

---

## Project Structure

* `Config.conf`: Cluster topology mapping `node_id`, `host`, and `port`.
* `raft.proto`: Protocol Buffers definition for gRPC messages and RPC services.
* `server.py`: Implementation of the Raft state machine, timers, RPC handlers, and key-value store.
* `client.py`: Interactive CLI tool to query and test the cluster.
* `requirements.txt`: Python dependencies (`grpcio`, `grpcio-tools`).
* `SOLUTIONS.md`: Reference solutions for the lab exercises.

---

## Setup & Usage Guide

### 1. Install Dependencies & Generate gRPC Code
```bash
pip install -r requirements.txt
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. raft.proto
```

### 2. Start the Cluster
Open **3 separate terminal windows** and start each node defined in `Config.conf`:
```bash
# Terminal 1 (Node 0)
python server.py 0

# Terminal 2 (Node 1)
python server.py 1

# Terminal 3 (Node 2)
python server.py 2
```

### 3. Run the Client
Open a **4th terminal window** and launch the interactive client:
```bash
python client.py
```

---

## Usage Examples & Expected Output

### Example 1: Leader Election & Key-Value Replication
```text
The client starts
> connect localhost 50051
> getleader
1 localhost:50052
> setval course distributed_systems
> connect localhost 50053
> getval course
distributed_systems
```

### Example 2: Simulating Leader Failure (`suspend`)
```text
> connect localhost 50052
> suspend 10
> connect localhost 50051
> getleader
2 localhost:50053
```

---

## Lab Exercises

1. **Atomic Increment (`INCR <key>`):** Extend the gRPC service and Raft log to atomically increment numeric keys by `1` (initializing missing keys to `"1"`).
2. **Key Expiration / TTL (`EXPIRE <key> <seconds>`):** Replicate an absolute expiration timestamp (`time.time() + seconds`) so expired keys are deterministically deleted across all replicas.
3. **Delete Operation (`DEL <key>`) & 5-Node Scaling:** Add log-replicated key deletion and expand `Config.conf` to 5 nodes to test quorum tolerance (`3/5` majority).
