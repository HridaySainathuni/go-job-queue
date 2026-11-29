# Decisions

A log of design decisions for go-job-queue. Newest first.

## 2026-11-29: Replicate enqueue commands through the Raft log (Milestone 3)

- Choice: enqueue is replicated by appending a JSON command
  (`{"op": "enqueue", "job": ...}`) to the Raft log. The leader assigns
  the job ID before appending, and each node's FSM applies every
  committed command to its local queue with `Queue.EnqueueApplied`,
  so all nodes store the same jobs with the same IDs in the same order.
  Only the leader accepts writes; a follower's `Enqueue` returns
  `ErrNotLeader`.
- Alternatives considered: letting any node accept a write and forward
  it to the leader; replicating whole queue state instead of commands;
  and resolving conflicting writes from multiple nodes.
- Why the log: the Raft log gives every node one agreed order of
  commands, so replicas cannot diverge and no conflict resolution is
  needed. The leader assigns the ID up front, so the ID is the same on
  every replica and the FSM apply stays idempotent through the existing
  idempotency-key and ID checks. Leader-only writes keep the rule
  simple: one writer, no forwarding path to test. Replicating whole
  state would move more data on every write and would need a merge
  step; a command log moves only the new job.
- Scope accepted: only enqueue is replicated in this milestone. Lease,
  ack, and nack stay local to each node, so a job leased on one node is
  not yet visible as leased on the others. Snapshots carry no state
  yet, so log compaction is not implemented. Those land in later
  milestones.

## 2026-11-29: Raft library is hashicorp/raft (Milestone 3)

- Choice: consensus uses `github.com/hashicorp/raft` v1.7.3, with the
  Raft log and stable store on BoltDB via
  `github.com/hashicorp/raft-boltdb/v2` v2.3.1 (one `raft.db` file in
  the data directory) and file snapshots. Tests use the library's
  in-memory stores and transports.
- Alternatives considered: `etcd/raft`, Dragonboat, and writing a Raft
  implementation from scratch.
- Why hashicorp/raft: it is a mature, widely used implementation with a
  complete API (election, log replication, membership, snapshots), so
  the milestone is about wiring replication to the queue, not about
  debugging consensus. It ships a BoltDB store and an in-memory store,
  which matches the queue's existing BoltDB persistence and makes
  tests fast without disk. `etcd/raft` is lower level and would need
  more plumbing for the same result. Dragonboat is also capable but
  less familiar in this codebase and brings its own storage layer.
  Writing Raft from scratch was ruled out: consensus bugs are subtle
  and a portfolio milestone should not re-prove a solved problem.
- Tradeoff accepted: the library pins the storage and transport
  interfaces it expects, so the node wraps the library rather than
  owning the consensus protocol directly. That is the intended trade:
  a small, tested dependency in exchange for a proven election and
  replication implementation.

## 2026-11-25: Persistence backend is BoltDB (Milestone 2)

- Choice: jobs are stored in a BoltDB file (`go.etcd.io/bbolt` v1.4.0),
  one file (`queue.db`) in the server data directory.
- Alternatives considered: Pebble (a Log-Structured Merge-tree store from
  CockroachDB) and keeping the in-memory queue with a write-ahead log.
- Why BoltDB: it is a single-file embedded key/value store with
  transactions, so the queue needs no separate database process and no
  extra deployment. Pebble is built for high-write LSM workloads and
  brings more moving parts than a single-node queue needs right now.
  A write-ahead log on top of the in-memory queue would have meant
  building and testing a second storage layer for the same durability.
- Tradeoff accepted: BoltDB writes are serialized through a single
  writer transaction, so write throughput is bounded by one writer at a
  time. That is fine for a single-node queue at this stage; replication
  and higher write concurrency are later milestones.

## 2026-11-25: Persist on every mutation, reload on startup (Milestone 2)

- Choice: every mutation (enqueue, lease, ack, nack) is written to the
  BoltDB file inside a transaction before the call returns. On startup
  the queue loads all persisted jobs from the file and resumes with the
  same state, including lease state.
- Alternatives considered: periodic snapshots of the in-memory queue,
  and write-behind (acknowledge first, flush later).
- Why persist on every mutation: the acceptance criterion is that no
  acknowledged job is lost in a crash, and only a synchronous write
  gives that guarantee. Snapshots would lose every job enqueued since
  the last snapshot, and write-behind would lose jobs accepted just
  before a crash. The cost is one disk transaction per mutation, which
  is acceptable for a single-node queue.
- Reload on startup keeps the existing `Queue` API unchanged: callers
  see the same FIFO order, idempotency keys, and lease timeouts whether
  the queue was just created or reloaded from disk.

## 2026-11-24: Module and project layout (Milestone 1)

- Module: `github.com/HridaySainathuni/go-job-queue`, Go 1.23.
- Layout: `cmd/server` holds the node entry point; `internal/queue` holds
  the queue itself. The queue is an internal package because it is an
  implementation detail of this service, not a library for other modules.
- The server binary in this milestone only starts the in-memory queue and
  waits for a shutdown signal. The gRPC API, persistence, and replication
  land in later milestones and will build on the same `Queue` type.
