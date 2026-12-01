# Raft Consensus Algorithm

## Overview
This lab introduces the **Raft consensus algorithm** by implementing a simplified, fault-tolerant, distributed key-value store in Python using **gRPC**. Multiple server nodes coordinate across a network to elect a single leader and replicate state changes across a cluster so that all nodes agree on the exact same key-value data—even when individual nodes crash or temporarily lose connectivity.

---

## Theoretical Background & Consensus Properties

In distributed systems, **consensus** requires multiple independent processes (servers) to agree on a single data value or sequence of operations. Once a decision is reached, it is final. Any fault-tolerant consensus protocol must satisfy four formal properties:

1. **Validity:** If a process decides on a value $v$, then $v$ must have been proposed by some valid process.
2. **Agreement:** Every non-faulty process must decide on the exact same value.
3. **Termination:** Every non-faulty process must eventually reach a decision within a finite number of steps.
4. **Integrity:** Every process decides at most once, and if all processes propose the same value $v$, then any process that decides must choose $v$.

Raft achieves these properties through **State Machine Replication (SMR)**: if every server starts in the same initial state and executes the exact same sequence of deterministic log commands in the exact same order, every server will arrive at the exact same final state.

---

## Detailed Explanation of the Raft Implementation

This implementation decomposes Raft into four core mechanisms: **State Machine & Terms**, **Leader Election**, **Log Replication**, and **Concurrency / Failure Simulation**.

### 1. Node States and Logical Terms
* **States:** At any moment, each node operates in one of three states:
  * **Follower (`F`):** Passive responder. All nodes boot into `Follower` mode. Followers never issue RPCs on their own; they only reply to `RequestVote` and `AppendEntries` RPCs from candidates and leaders.
  * **Candidate (`C`):** Transitional campaigning state entered when a follower's election timer expires without hearing from a leader.
  * **Leader (`L`):** Active coordinator. Handles all client write requests, appends commands to its local log, replicates entries to followers, advances the commit index, and sends periodic heartbeats (`50ms`) to suppress new elections.
* **Logical Terms:** Time is divided into consecutive integers called **terms** (`self.term`), acting as a logical clock.
  * Every RPC carries the sender's `term`.
  * **Higher-Term Rule:** If any node receives a request or response containing a `term > self.term`, it immediately updates `self.term = received_term`, resets `self.voted = False`, and reverts to `Follower` (`F`).
  * **Stale-Term Rule:** If a node receives an RPC with `term < self.term`, it rejects the RPC immediately.

```text
                  Starts up
                     │
                     ▼
               ┌───────────┐
      ┌───────►│ Follower  │◄──────────────────┐
      │        └─────┬─────┘                   │
      │              │ Election timeout        │ Discovers current leader
      │              │ (No heartbeat)          │ or higher term
      │              ▼                         │
      │        ┌───────────┐                   │
      │   ┌───►│ Candidate ├───────────────────┤
      │   │    └─────┬─────┘                   │
      │   │          │ Receives votes          │
      │   └──────────┘ from majority           │
      │  Election timeout                      ▼
      │  (Split vote)                    ┌───────────┐
      └──────────────────────────────────┤  Leader   │
         Discovers higher term           └───────────┘
```

### 2. Leader Election (`RequestVote` RPC)
1. **Randomized Election Timeouts:** Upon becoming a follower, a node sets `self.timeout = random.uniform(0.150, 0.300)` (`150ms–300ms`). Randomization prevents multiple followers from timing out at the exact same instant and endlessly splitting the vote.
2. **Campaigning (`candidate_declaration`):** When `follower_action()` fires, the node increments `self.term`, transitions to `Candidate`, votes for itself (`self.voted = True`, `self.votes[ID] = 1`), and spawns parallel threads calling `RequestVote` on every peer in `Config.conf`.
3. **Log Up-to-Date Safety Check (`Handler.RequestVote`):** A voter grants its vote at most once per term (`not self.voted`) **only if** the candidate's log is at least as up-to-date as its own:
   * Either the candidate's last log entry has a higher term (`request.last_log_term > last_log_term`), **or**
   * Both logs end in the same term and the candidate's log is at least as long (`request.last_log_term == last_log_term and request.last_log_index >= last_log_index`).
4. **Election Outcome (`candidate_action`):**
   * If `sum(self.votes) > len(SERVERS_INFO) // 2` (strict majority, e.g., 2 out of 3), the candidate becomes **Leader**, sets its timer interval to `0.050` seconds (`50ms`), and immediately sends heartbeats.
   * Otherwise, it reverts to **Follower** with a fresh random timeout.

### 3. Log Replication & Commitment (`AppendEntries` RPC)
1. **Log Structure:** Each log entry in `self.log` is a dictionary:
   ```python
   {"term": 1, "update": {"command": "set", "key": "x", "value": "10"}}
   ```
   *(Note: Raft log indices are 1-based conceptually, while Python's `self.log` list is 0-based.)*
2. **Leader Pointers (`nextIndex` & `matchIndex`):**
   * `nextIndex[i]`: Index of the next log entry the leader will send to follower `i` (initialized to `len(self.log) + 1`).
   * `matchIndex[i]`: Highest log index known to be safely replicated on follower `i` (initialized to `0`).
3. **Client Write Forwarding (`Handler.SetVal`):**
   * If a client sends `setval` to the **Leader**, the leader appends the entry to `self.log` and returns `True`.
   * If a client sends `setval` to a **Follower**, the follower transparently opens a gRPC channel to `SERVERS_INFO[self.leaderid]` and forwards the `SetVal` RPC.
4. **Consistency Check (`Handler.AppendEntries`):**
   * Each `AppendEntries` RPC carries `prev_log_index` (`nextIndex[id] - 1`) and `prev_log_term`.
   * If the follower's log has fewer entries than `prev_log_index`, it returns `result = False`. The leader then decrements `nextIndex[id]` by 1 and retries on the next heartbeat until the logs align.
   * Once aligned, the follower truncates any conflicting uncommitted entries (`self.log = self.log[:request.prev_log_index]`), appends the new entry, and returns `result = True`.
5. **Quorum Commit & State Machine Application (`leader_check`):**
   * In `leader_check()`, the leader counts how many nodes have `matchIndex[i] >= self.commitIndex + 1`.
   * Once a strict majority (`> N // 2`) holds the entry, the leader increments `self.commitIndex` and applies all entries between `lastApplied` and `commitIndex` into `self.database[key] = value`.
   * Subsequent heartbeats carry `leader_commit = self.commitIndex`, instructing followers to apply the committed entries to their own `self.database` dictionaries.

### 4. Concurrency & Failure Simulation (`Suspend`)
* **Timer Threading:** `server.py` uses `threading.Timer` to schedule asynchronous election timeouts and heartbeat loops, while `grpc.server(futures.ThreadPoolExecutor(max_workers=10))` handles incoming RPCs concurrently.
* **Simulated Crash (`gotosleep` / `wakeup`):** Calling `suspend <seconds>` sets `self.sleep = True` and schedules `self.wakeup` after `<seconds>`. While `self.sleep` is `True`, all timer callbacks immediately exit (`if self.sleep: return`) and all incoming gRPC methods return `StatusCode.UNAVAILABLE`, accurately simulating a crashed or network-partitioned node.

---

## Project Structure

* `Config.conf`: Cluster topology mapping `node_id`, `host`, and `port`.
* `raft.proto`: Protocol Buffers definition for gRPC messages and RPC services.
* `server.py`: Complete Raft node state machine, timers, RPC handlers, and key-value store.
* `client.py`: Interactive CLI tool to connect to nodes and test cluster operations.
* `requirements.txt`: Python package dependencies (`grpcio`, `grpcio-tools`).
* `SOLUTIONS.md`: Reference solutions for the lab exercises.

---

## Fully Commented Source Files

### 1. `Config.conf`
```text
0 localhost 50051  # Node ID 0 runs on localhost port 50051
1 localhost 50052  # Node ID 1 runs on localhost port 50052
2 localhost 50053  # Node ID 2 runs on localhost port 50053
```

### 2. `raft.proto`
```protobuf
syntax = "proto3"; // Specify Protocol Buffers v3 syntax

// Define the gRPC service implemented by every Raft server node
service Service {
    // Election RPC: invoked by Candidates to gather votes from peers
    rpc RequestVote(RequestTermIdMessage) returns (TermResultMessage);

    // Replication & Heartbeat RPC: invoked by Leaders to replicate log entries or send heartbeats
    rpc AppendEntries(AppendTermIdMessage) returns (TermResultMessage);

    // Testing RPC: forces a node to sleep for N seconds to simulate a crash/partition
    rpc Suspend(PeriodMessage) returns (EmptyMessage);

    // Client Discovery RPC: returns the ID and address of the current known Leader
    rpc GetLeader(EmptyMessage) returns (LeaderMessage);

    // Client Write RPC: appends a key-value update to the Raft log
    rpc SetVal(KeyValMessage) returns (SuccessMessage);

    // Client Read RPC: reads a committed key from the node's local state machine
    rpc GetVal(KeyMessage) returns (SuccessValMessage);
}

// Message carrying a key-value pair for SetVal requests
message KeyValMessage {
    string key = 1;    // Database key name
    string value = 2;  // Database value string
}

// Generic boolean acknowledgement response
message SuccessMessage {
    bool success = 1;  // True if operation succeeded, False otherwise
}

// Message carrying a single key for GetVal requests
message KeyMessage {
    string key = 1;    // Database key name to look up
}

// Response message for GetVal queries
message SuccessValMessage {
    bool success = 1;  // True if key exists in local committed database
    string value = 2;  // Value associated with key (or "None" if missing)
}

// Request arguments for RequestVote RPC
message RequestTermIdMessage {
    int32 term = 1;            // Candidate's current election term
    int32 id = 2;              // Candidate's unique node ID
    int32 last_log_index = 3;  // Index of candidate's highest log entry (for log completeness check)
    int32 last_log_term = 4;   // Term of candidate's highest log entry (for log completeness check)
}

// State machine command stored inside a log entry
message Update {
    string command = 1;  // Operation type (e.g., "set")
    string key = 2;      // Target key
    string value = 3;    // Target value
}

// Single Raft log entry combining the term it was created in and the state machine update
message Entry {
    int32 term = 1;      // Term when entry was received by the leader
    Update update = 2;   // Command payload to apply to the key-value store
}

// Request arguments for AppendEntries RPC
message AppendTermIdMessage {
    int32 term = 1;              // Leader's current term
    int32 id = 2;                // Leader's node ID (so followers can redirect clients)
    int32 prev_log_index = 3;    // Index of log entry immediately preceding new entries
    int32 prev_log_term = 4;     // Term of prev_log_index entry
    repeated Entry entries = 5;  // Log entries to replicate (empty list when sending heartbeats)
    int32 leader_commit = 6;     // Leader's current commitIndex
}

// Standard Raft response for RequestVote and AppendEntries
message TermResultMessage {
    int32 term = 1;    // Responder's currentTerm (for leader/candidate to step down if outdated)
    bool result = 2;   // True if vote granted or AppendEntries consistency check passed
}

// Request argument for Suspend RPC
message PeriodMessage {
    int32 period = 1;  // Number of seconds the node should remain suspended
}

// Empty placeholder message for RPCs requiring no input or output fields
message EmptyMessage {}

// Response message for GetLeader RPC
message LeaderMessage {
    int32 leader = 1;    // Node ID of the current leader
    string address = 2;  // "host:port" string of the current leader
}
```

### 3. `server.py`
```python
import sys                              # Access command-line arguments (sys.argv[1] for node ID)
import os                               # Force-exit process on fatal errors (os._exit)
from threading import Thread, Timer     # Thread for parallel RPC calls; Timer for async Raft timeouts
from concurrent import futures          # ThreadPoolExecutor for concurrent gRPC request handling
import random                           # Generate randomized election timeouts (150ms - 300ms)

import grpc                             # Core gRPC runtime library
import raft_pb2 as pb2                  # Auto-generated Protobuf message classes
import raft_pb2_grpc as pb2_grpc        # Auto-generated gRPC servicer and stub classes

ID = int(sys.argv[1])                   # Parse this server's integer node ID from CLI argument
SERVERS_INFO = {}                       # Global map of {node_id: "host:port"} loaded from Config.conf


class Server:
    """Encapsulates core Raft state variables, timers, election logic, and log replication."""

    def __init__(self):
        self.state = "F"                # Current Raft role: "F" (Follower), "C" (Candidate), "L" (Leader)
        self.term = 0                   # Current logical term (monotonically increasing integer)
        self.id = ID                    # This node's unique integer ID
        self.voted = False              # True if this node has already cast a vote in self.term
        self.leaderid = -1              # ID of the known leader for the current term (-1 if unknown)
        self.sleep = False              # Simulated failure flag controlled by Suspend RPC
        self.timeout = None             # Current timer duration in seconds
        self.timer = None               # Active threading.Timer instance
        self.threads = []               # List of active worker threads for outgoing RPCs
        self.votes = []                 # List tracking votes received per node during an election
        self.commitIndex = 0            # Highest log index known to be committed across a majority
        self.lastApplied = 0            # Highest log index already executed on self.database
        self.database = {}              # In-memory key-value state machine dictionary
        self.log = []                   # Replicated log: list of {"term": int, "update": dict}
        self.nextIndex = []             # Leader-only: next log index to send to each peer
        self.matchIndex = []            # Leader-only: highest log index confirmed replicated on each peer
        self.start()                    # Start the Raft state machine immediately upon initialization

    def start(self):
        """Initialize random election timeout and enter the Follower state."""
        self.set_timeout()                                  # Choose random timeout between 0.15s and 0.30s
        self.timer = Timer(0, self.follower_declaration)     # Schedule immediate Follower initialization
        self.timer.start()                                  # Start background timer thread

    def set_timeout(self):
        """Pick a randomized election timeout (150ms-300ms) to prevent split votes."""
        if self.sleep:                                      # Do not modify timers while suspended
            return
        self.timeout = random.uniform(0.150, 0.300)         # Uniform random float in [0.150, 0.300]

    def restart_timer(self, time, func):
        """Cancel any existing timer and start a new one calling `func` after `time` seconds."""
        if self.timer:                                      # Safely cancel previous timer if active
            self.timer.cancel()
        self.timer = Timer(time, func)                      # Create new timer with target callback
        self.timer.start()                                  # Start countdown

    def update_state(self, state):
        """Transition node role ('F', 'C', or 'L') if not suspended."""
        if self.sleep:
            return
        self.state = state

    def update_term(self, term):
        """Advance to a newer term and reset voting eligibility for that term."""
        if self.sleep:
            return
        self.voted = False                                  # Node can vote once in the new term
        self.term = term                                    # Update logical clock

    def follower_declaration(self):
        """Enter Follower state and arm the election timeout timer."""
        if self.sleep:
            return
        self.update_state("F")                              # Set role to Follower
        print(f"I am a follower. Term: {self.term}")        # Log current role and term to console
        self.restart_timer(self.timeout, self.follower_action)  # Expect heartbeat before self.timeout

    def follower_action(self):
        """Triggered when election timeout expires without a heartbeat from the leader."""
        if self.sleep or self.state != "F":                 # Ignore if suspended or no longer a follower
            return
        print("The leader is dead")                         # Announce suspected leader failure
        self.leaderid = -1                                  # Clear stale leader ID
        self.candidate_declaration()                        # Transition to Candidate and start election

    def candidate_declaration(self):
        """Increment term, vote for self, and campaign for leadership."""
        if self.sleep:
            return
        self.update_term(self.term + 1)                     # Start a new term
        self.update_state("C")                              # Set role to Candidate
        self.voted = True                                   # Vote for self
        self.leaderid = self.id                             # Tentatively record self as leader
        print(f"I am a candidate. Term: {self.term}")
        print(f"Voted for node {self.id}")
        self.restart_timer(self.timeout, self.candidate_action)  # Set timer to tally election results
        self.candidate_election()                           # Send RequestVote RPCs to all peers

    def candidate_election(self):
        """Broadcast RequestVote RPCs concurrently to every other server in the cluster."""
        if self.sleep or self.state != "C":
            return
        self.votes = [0 for _ in range(len(SERVERS_INFO))]  # Reset vote tally vector to 0s
        self.threads = []                                   # Reset RPC thread list
        for k, v in SERVERS_INFO.items():                   # Iterate over all configured servers
            if k == ID:
                self.votes[k] = 1                           # Automatically count own vote
                continue
            self.threads.append(Thread(target=self.request, args=(k, v)))  # Create thread per peer
        for t in self.threads:
            t.start()                                       # Launch all RequestVote RPCs in parallel

    def candidate_action(self):
        """Evaluate election outcome after election timeout expires."""
        if self.sleep or self.state != "C":
            return
        for t in self.threads:
            t.join(0)                                       # Non-blocking join on vote request threads

        print("Votes received")

        if sum(self.votes) > (len(self.votes) // 2):        # Check for strict majority (> N/2)
            self.timeout = 0.050                            # Set heartbeat interval to 50ms
            self.leader_declaration()                       # Win election -> become Leader
        else:
            self.set_timeout()                              # Lost or split vote -> pick new random timeout
            self.follower_declaration()                     # Step down to Follower

    def leader_declaration(self):
        """Initialize Leader volatile state and begin sending heartbeats."""
        if self.sleep:
            return
        self.update_state("L")                              # Set role to Leader
        print(f"I am a leader, Term: {self.term}")
        self.leaderid = self.id                             # Confirm self as cluster leader
        self.nextIndex = [(len(self.log) + 1) for _ in SERVERS_INFO]  # Optimistically set nextIndex
        self.matchIndex = [0 for _ in SERVERS_INFO]         # Reset replicated match indices to 0
        self.leader_action()                                # Immediately send initial heartbeats

    def leader_action(self):
        """Send AppendEntries RPCs (heartbeats or log entries) to all followers."""
        if self.sleep or self.state != "L":
            return
        self.threads = []
        for k, v in SERVERS_INFO.items():                   # Loop through all peers
            if k == ID:
                continue                                    # Skip sending RPC to self
            self.threads.append(Thread(target=self.heartbeat, args=(k, v)))  # Spawn replication thread
        for t in self.threads:
            t.start()                                       # Execute heartbeats concurrently
        self.restart_timer(self.timeout, self.leader_check) # Schedule commit evaluation in 50ms

    def leader_check(self):
        """Check if a majority replicated new entries, advance commitIndex, and apply to database."""
        if self.sleep or self.state != "L":
            return
        for t in self.threads:
            t.join(0)                                       # Non-blocking join on heartbeat threads

        self.nextIndex[ID] = len(self.log) + 1              # Update leader's own nextIndex
        self.matchIndex[ID] = len(self.log)                 # Update leader's own matchIndex

        # Count how many nodes have replicated at least index (commitIndex + 1)
        commits = sum(1 for element in self.matchIndex if element >= self.commitIndex + 1)

        if commits > (len(self.matchIndex) // 2):           # Strict majority required to commit
            self.commitIndex += 1                           # Advance commitIndex safely

        while self.commitIndex > self.lastApplied:          # Apply all committed but unapplied entries
            entry = self.log[self.lastApplied]["update"]    # Fetch entry at 0-based index lastApplied
            self.database[entry["key"]] = entry["value"]    # Execute state machine write
            self.lastApplied += 1                           # Advance lastApplied pointer

        self.leader_action()                                # Trigger next heartbeat cycle

    def request(self, id, address):
        """Worker method sending a single RequestVote RPC to peer `id` at `address`."""
        if self.sleep or self.state != "C":
            return

        channel = grpc.insecure_channel(address)            # Open gRPC channel to peer
        stub = pb2_grpc.ServiceStub(channel)                # Create client stub
        last_log_term = 0 if len(self.log) == 0 else self.log[-1]["term"]  # Term of last local entry
        message = pb2.RequestTermIdMessage(
            term=int(self.term),
            id=int(self.id),
            last_log_index=len(self.log),
            last_log_term=last_log_term,
        )
        try:
            response = stub.RequestVote(message)            # Synchronous RPC call to peer
            if response.term > self.term:                   # Peer has a newer term -> step down
                self.update_term(response.term)
                self.set_timeout()
                self.follower_declaration()
            elif response.result:                           # Peer granted its vote
                self.votes[id] = 1
        except grpc.RpcError:                               # Peer unreachable or suspended; ignore
            return

    def heartbeat(self, id, address):
        """Worker method sending an AppendEntries RPC (heartbeat + optional log entry) to peer `id`."""
        if self.sleep or (self.state != "L"):
            return

        channel = grpc.insecure_channel(address)
        stub = pb2_grpc.ServiceStub(channel)

        entries = []                                        # Empty list means pure heartbeat
        if self.nextIndex[id] <= len(self.log):             # Follower is missing log entries
            entries = [self.log[self.nextIndex[id] - 1]]    # Send next missing entry (0-based index)

        prev_log_term = 0                                   # Term of entry immediately before new ones
        if self.nextIndex[id] > 1:
            prev_log_term = self.log[self.nextIndex[id] - 2]["term"]

        message = pb2.AppendTermIdMessage(
            term=int(self.term),
            id=int(self.id),
            prev_log_index=self.nextIndex[id] - 1,
            prev_log_term=prev_log_term,
            entries=entries,
            leader_commit=self.commitIndex,
        )

        try:
            response = stub.AppendEntries(message)          # Send AppendEntries RPC
            if response.term > self.term:                   # Discovered higher term -> abdicate leadership
                self.update_term(response.term)
                self.set_timeout()
                self.follower_declaration()
            else:
                if response.result:                         # Follower accepted entry / heartbeat
                    if len(entries) != 0:
                        self.matchIndex[id] = self.nextIndex[id]  # Update highest replicated index
                        self.nextIndex[id] += 1             # Advance nextIndex for this follower
                else:                                       # Log inconsistency -> backtrack nextIndex
                    self.nextIndex[id] = max(1, self.nextIndex[id] - 1)
                    self.matchIndex[id] = min(self.matchIndex[id], (self.nextIndex[id] - 1))
        except grpc.RpcError:                               # Follower unreachable or suspended
            return

    def gotosleep(self, period):
        """Simulate node crash/partition for `period` seconds."""
        self.sleep = True                                   # Block all timers and incoming RPCs
        self.restart_timer(int(period), self.wakeup)        # Schedule wakeup after `period` seconds

    def wakeup(self):
        """Resume normal Raft operation after suspension period ends."""
        self.sleep = False                                  # Re-enable timers and RPCs
        if self.state == "L":
            self.leader_action()                            # Resume heartbeats (or step down on reply)
        elif self.state == "C":
            self.candidate_action()                         # Resume candidate state
        else:
            self.follower_action()                          # Check for leader or start election


class Handler(pb2_grpc.ServiceServicer, Server):
    """Implements gRPC server endpoints defined in raft.proto."""

    def __init__(self):
        super().__init__()                                  # Initialize parent Server Raft state

    def _check_suspended(self, context):
        """Return True and abort RPC with UNAVAILABLE status if node is currently suspended."""
        if self.sleep:
            context.set_details("Server suspended")
            context.set_code(grpc.StatusCode.UNAVAILABLE)
            return True
        return False

    def RequestVote(self, request, context):
        """Handle incoming RequestVote RPC from a Candidate."""
        if self._check_suspended(context):
            return pb2.TermResultMessage()

        reply = {"term": int(self.term), "result": False}   # Default: reject vote

        if request.term > self.term:                        # Candidate has newer term -> update & step down
            self.update_term(request.term)
            self.follower_declaration()

        # Grant vote only if in same term, haven't voted yet, and currently a Follower
        if request.term == self.term and not self.voted and self.state == "F":
            last_log_index = len(self.log)
            last_log_term = 0 if last_log_index == 0 else self.log[-1]["term"]

            # Raft safety check: candidate's log must be at least as up-to-date as receiver's log
            log_ok = (request.last_log_term > last_log_term) or (
                request.last_log_term == last_log_term and request.last_log_index >= last_log_index
            )

            if log_ok:
                self.voted = True                           # Record that vote has been spent this term
                self.leaderid = request.id                  # Track candidate as tentative leader
                print(f"Voted for node {request.id}")
                reply = {"term": int(self.term), "result": True}
                self.restart_timer(self.timeout, self.follower_action)  # Reset election timer

        return pb2.TermResultMessage(**reply)

    def AppendEntries(self, request, context):
        """Handle incoming AppendEntries RPC (heartbeat or log replication) from Leader."""
        if self._check_suspended(context):
            return pb2.TermResultMessage()

        reply = {"term": int(self.term), "result": False}

        if request.term >= self.term:                       # Valid leader in current or newer term
            if request.term > self.term or self.state != "F":
                self.update_term(request.term)              # Sync term and reset vote flag
                self.follower_declaration()                 # Step down if Candidate or stale Leader
            self.leaderid = request.id                      # Record active leader ID

            if len(self.log) < request.prev_log_index:      # Missing preceding entries -> reject
                if self.state == "F":
                    self.restart_timer(self.timeout, self.follower_action)
            else:
                # Truncate any conflicting entries beyond prev_log_index
                if len(self.log) > request.prev_log_index:
                    self.log = self.log[: request.prev_log_index]

                # Append new log entry if this is not just an empty heartbeat
                if len(request.entries) != 0:
                    entry = request.entries[0]
                    self.log.append(
                        {
                            "term": entry.term,
                            "update": {
                                "command": entry.update.command,
                                "key": entry.update.key,
                                "value": entry.update.value,
                            },
                        }
                    )

                # Advance commitIndex up to leader_commit and apply committed entries locally
                if request.leader_commit > self.commitIndex:
                    self.commitIndex = min(request.leader_commit, len(self.log))
                    while self.commitIndex > self.lastApplied:
                        update = self.log[self.lastApplied]["update"]
                        self.database[update["key"]] = update["value"]
                        self.lastApplied += 1

                reply = {"term": int(self.term), "result": True}
                self.restart_timer(self.timeout, self.follower_action)  # Reset election timer

        return pb2.TermResultMessage(**reply)

    def Suspend(self, request, context):
        """Handle client Suspend RPC to put node to sleep for `request.period` seconds."""
        if self._check_suspended(context):
            return pb2.EmptyMessage()

        period = request.period
        print(f"Command from client: suspend {period}")
        self.gotosleep(period)                              # Enter sleep mode
        print(f"Sleeping for {period} seconds")
        return pb2.EmptyMessage()

    def GetLeader(self, request, context):
        """Handle client GetLeader RPC by returning known leader ID and address."""
        if self._check_suspended(context):
            return pb2.LeaderMessage()

        print("Command from client: getleader")
        if self.leaderid != -1:                             # Leader is known
            reply = {"leader": int(self.leaderid), "address": SERVERS_INFO[self.leaderid]}
            print(f"{int(self.leaderid)} {SERVERS_INFO[self.leaderid]}")
            return pb2.LeaderMessage(**reply)
        return pb2.LeaderMessage()                          # Return empty message if election in progress

    def SetVal(self, request, context):
        """Handle client SetVal RPC: append to log if Leader, or forward to Leader if Follower."""
        if self._check_suspended(context):
            return pb2.SuccessMessage()

        reply = {"success": False}
        if self.state == "L":                               # This node is Leader -> append to local log
            self.log.append(
                {
                    "term": self.term,
                    "update": {"command": "set", "key": request.key, "value": request.value},
                }
            )
            reply = {"success": True}
        elif self.state == "F" and self.leaderid != -1:     # Follower -> forward write to current Leader
            channel = grpc.insecure_channel(SERVERS_INFO[self.leaderid])
            stub = pb2_grpc.ServiceStub(channel)
            message = pb2.KeyValMessage(key=request.key, value=request.value)
            try:
                response = stub.SetVal(message)
                reply = {"success": response.success}
            except grpc.RpcError:
                print("Leader is not available")
        return pb2.SuccessMessage(**reply)

    def GetVal(self, request, context):
        """Handle client GetVal RPC by reading from this node's committed local database."""
        if self._check_suspended(context):
            return pb2.SuccessValMessage()

        if request.key in self.database:                    # Key exists in committed state machine
            return pb2.SuccessValMessage(success=True, value=self.database[request.key])
        return pb2.SuccessValMessage(success=False, value="None")  # Key not found or not yet committed


def serve():
    """Start the gRPC server listening on this node's configured host:port."""
    print(f"The server starts at {SERVERS_INFO[ID]}")
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))  # Create multi-threaded gRPC server
    pb2_grpc.add_ServiceServicer_to_server(Handler(), server)         # Register Raft Handler
    server.add_insecure_port(SERVERS_INFO[ID])                        # Bind to host:port from Config.conf
    try:
        server.start()                                  # Begin accepting incoming RPCs
        server.wait_for_termination()                   # Block main thread until interrupted
    except grpc.RpcError:
        print("Unexpected Error")
        os._exit(0)
    except KeyboardInterrupt:
        print("Shutting Down")
        os._exit(0)


def configuration():
    """Parse Config.conf to populate global SERVERS_INFO dictionary."""
    with open("Config.conf") as f:
        global SERVERS_INFO
        for line in f:
            if line.strip():                            # Skip blank lines
                parts = line.split()                    # Split "<id> <address> <port>"
                id, address, port = parts[0], parts[1], parts[2]
                SERVERS_INFO[int(id)] = f"{address}:{port}"


def run():
    """Entry point: load cluster config and start gRPC server."""
    configuration()
    serve()


if __name__ == "__main__":
    run()
```

### 4. `client.py`
```python
import sys                          # Used for clean program exit (sys.exit)
import grpc                         # Core gRPC client library
import raft_pb2 as pb2              # Generated Protobuf message definitions
import raft_pb2_grpc as pb2_grpc    # Generated gRPC service stubs

SERVER_ADDRESS = None               # Target server IP/hostname set via `connect`
SERVER_PORT = None                  # Target server port set via `connect`


def get_stub():
    """Create and return a gRPC ServiceStub for the currently connected server."""
    if SERVER_ADDRESS is None or SERVER_PORT is None:      # Guard against commands run before `connect`
        print("Not connected to any server. Use: connect <address> <port>")
        return None
    channel = grpc.insecure_channel(f"{SERVER_ADDRESS}:{SERVER_PORT}")  # Open plaintext gRPC channel
    return pb2_grpc.ServiceStub(channel)                   # Wrap channel in ServiceStub


def connect(address, port):
    """Store target server address and port for subsequent RPC commands."""
    global SERVER_ADDRESS, SERVER_PORT
    SERVER_ADDRESS = address
    SERVER_PORT = port


def get_leader():
    """Query the connected node for the current cluster leader's ID and address."""
    stub = get_stub()
    if not stub:
        return
    try:
        response = stub.GetLeader(pb2.EmptyMessage())      # Invoke GetLeader RPC
        if response.address:                               # Leader is known
            print(f"{response.leader} {response.address}")
        else:                                              # No leader elected yet
            print("Nothing")
    except grpc.RpcError:                                  # Target server is down or suspended
        print("Server is not available")


def suspend(period):
    """Instruct the connected node to simulate failure by sleeping for `period` seconds."""
    stub = get_stub()
    if not stub:
        return
    try:
        stub.Suspend(pb2.PeriodMessage(period=period))     # Invoke Suspend RPC
    except grpc.RpcError:
        print("Server is not available")


def getVal(key):
    """Fetch the committed value of `key` from the connected node."""
    stub = get_stub()
    if not stub:
        return
    try:
        response = stub.GetVal(pb2.KeyMessage(key=key))    # Invoke GetVal RPC
        print(response.value)                              # Display value or "None"
    except grpc.RpcError:
        print("Server is not available")


def setVal(key, value):
    """Send a key-value write request to the connected node (forwarded to leader if needed)."""
    stub = get_stub()
    if not stub:
        return
    try:
        response = stub.SetVal(pb2.KeyValMessage(key=key, value=value))  # Invoke SetVal RPC
        if not response.success:
            print("Something went wrong")                  # E.g., cluster has no active leader
    except grpc.RpcError:
        print("Server is not available")


def check(intended_args, received_args):
    """Validate CLI argument count; return True if invalid so caller skips execution."""
    if received_args < intended_args:
        print("Not enough arguments")
        return True
    elif received_args > intended_args:
        print("Too many arguments")
        return True
    return False


def quit_client():
    """Terminate the interactive CLI client."""
    print("The client ends")
    sys.exit()


def client():
    """Main Read-Eval-Print Loop (REPL) parsing user commands."""
    print("The client starts")
    while True:
        try:
            input_buffer = input("> ").strip()             # Read user input and trim whitespace
            if not input_buffer:                           # Ignore empty lines
                continue

            parts = input_buffer.split()                   # Tokenize input by whitespace
            command = parts[0]                             # First token is command name
            command_args = parts[1:]                       # Remaining tokens are arguments

            if command == "connect":
                if not check(2, len(command_args)):
                    connect(command_args[0], command_args[1])
            elif command == "getleader":
                if not check(0, len(command_args)):
                    get_leader()
            elif command == "suspend":
                if not check(1, len(command_args)):
                    suspend(int(command_args[0]))
            elif command == "quit":
                if not check(0, len(command_args)):
                    quit_client()
            elif command == "getval":
                if not check(1, len(command_args)):
                    getVal(command_args[0])
            elif command == "setval":
                if not check(2, len(command_args)):
                    setVal(command_args[0], command_args[1])
            else:
                print(f"command: {command}, is not supported")
        except KeyboardInterrupt:                          # Handle Ctrl+C gracefully
            sys.exit()


if __name__ == "__main__":
    client()
```

---

## Setup & Installation

### 1. Install Python Dependencies
```bash
pip install -r requirements.txt
```

### 2. Compile Protocol Buffers (Optional)
If you modify `raft.proto`, regenerate `raft_pb2.py` and `raft_pb2_grpc.py`:
```bash
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. raft.proto
```

### 3. Launch the 3-Node Cluster
Open **3 separate terminal windows** and start each server process:
```bash
# Terminal 1 (Node 0 - localhost:50051)
python server.py 0

# Terminal 2 (Node 1 - localhost:50052)
python server.py 1

# Terminal 3 (Node 2 - localhost:50053)
python server.py 2
```

### 4. Launch the Interactive Client
Open a **4th terminal window**:
```bash
python client.py
```

---

## Comprehensive Usage Examples & Expected Outputs

### Example 1: Cluster Bootstrapping & Initial Leader Election
When all 3 servers start, they begin in `Term: 0` as `Follower`. Whichever node's randomized timeout (`150ms–300ms`) expires first increments to `Term: 1`, requests votes, and becomes `Leader`.

* **Node 1 Terminal (Elected Leader):**
  ```text
  The server starts at localhost:50052
  I am a follower. Term: 0
  The leader is dead
  I am a candidate. Term: 1
  Voted for node 1
  Votes received
  I am a leader, Term: 1
  ```
* **Node 0 & Node 2 Terminals (Followers):**
  ```text
  The server starts at localhost:50051
  I am a follower. Term: 0
  Voted for node 1
  I am a follower. Term: 1
  ```

### Example 2: Replicated Writes & Cross-Node Reads
Write a key-value pair to the leader (`Node 1`) and verify that `Node 0` and `Node 2` immediately receive and commit the replicated log entry.

* **Client Terminal:**
  ```text
  The client starts
  > connect localhost 50052
  > getleader
  1 localhost:50052
  > setval status active
  > setval version 1.0
  > connect localhost 50051
  > getval status
  active
  > connect localhost 50053
  > getval version
  1.0
  > getval missing_key
  None
  ```

### Example 3: Transparent Follower-to-Leader Request Forwarding
Clients do not need to connect directly to the leader to perform writes. When `setval` is sent to a follower (`Node 0`), `Node 0` forwards the request to the leader (`Node 1`), which replicates it back to all nodes.

* **Client Terminal:**
  ```text
  > connect localhost 50051
  > getleader
  1 localhost:50052
  > setval forwarded_key hello_raft
  > getval forwarded_key
  hello_raft
  ```

### Example 4: Leader Crash & Automatic Failover (`suspend`)
Simulate a leader crash by suspending `Node 1` (`localhost:50052`) for `10` seconds. The remaining two nodes (`Node 0` and `Node 2`) still form a majority (`2/3`), elect a new leader in `Term: 2`, and continue serving requests. When `Node 1` wakes up, it recognizes the higher term and steps down to `Follower`.

* **Client Terminal:**
  ```text
  > connect localhost 50052
  > suspend 10
  > connect localhost 50051
  > getleader
  2 localhost:50053
  > setval during_outage survived
  > getval during_outage
  survived
  ```
* **Node 1 Terminal (Suspended & Recovered):**
  ```text
  Command from client: suspend 10
  Sleeping for 10 seconds
  I am a follower. Term: 2
  ```
  *(Once `Node 1` rejoins as a follower in `Term: 2`, querying `getval during_outage` on `localhost:50052` will also return `survived` after log synchronization.)*

### Example 5: Loss of Quorum (Majority Failure)
Raft requires a strict majority ($\lfloor N/2 \rfloor + 1$) to elect a leader or commit log entries. If **2 out of 3 nodes** are suspended simultaneously, only 1 node remains active—so consensus cannot be reached until at least one node wakes up.

* **Client Terminal:**
  ```text
  > connect localhost 50052
  > suspend 15
  > connect localhost 50053
  > suspend 15
  > connect localhost 50051
  > getleader
  Nothing
  > setval blocked_write test_val
  Something went wrong
  ```

---

## Lab Exercises

### Core Lab Tasks
1. **Atomic Increment (`INCR <key>`):**
   * Extend `raft.proto`, `server.py`, and `client.py` to support `incr <key>`, which increments the integer stored at `<key>` by `1`.
   * If `<key>` does not exist yet, initialize it to `"1"`. Ensure the operation is replicated through the Raft log rather than computed locally before replication.
2. **Key Expiration / Time-To-Live (`EXPIRE <key> <seconds>`):**
   * Add an `expire <key> <seconds>` command that deletes `<key>` automatically once `<seconds>` have elapsed.
   * **Hint for Determinism:** Have the Leader calculate the absolute Unix expiration timestamp (`time.time() + seconds`) when creating the log entry so all followers expire the key at the exact same timestamp.

### Additional Exercises
3. **Delete Operation (`DEL <key>`) & 5-Node Cluster Scaling:**
   * Implement a log-replicated `del <key>` command (`DelVal` RPC) that removes `<key>` from `self.database`.
   * Update `Config.conf` to run a **5-node cluster** (`IDs 0–4` on ports `50051–50055`). Verify that the cluster tolerates **2 simultaneous node suspensions** (`3/5` quorum) but stalls commits if **3 nodes** are suspended.
4. **Crash Recovery via Persistent State on Disk:**
   * In real Raft deployments, `term`, `votedFor`, and `log` must survive process restarts (`Ctrl+C`).
   * Modify `Server` to serialize `self.term`, `self.voted`, `self.leaderid`, and `self.log` to a node-specific JSON file (`node_{ID}_state.json`) whenever they change, and reload them on startup so a restarted node replays its committed log into `self.database`.
5. **Cluster Diagnostics (`GetStatus` RPC & `status` CLI Command):**
   * Add a `GetStatus` RPC that returns a node's current `state` (`F`/`C`/`L`), `term`, `commitIndex`, `lastApplied`, and `log` length.
   * Add a `status` command to `client.py` to inspect and compare log indices across all nodes during normal operation and partitions.
