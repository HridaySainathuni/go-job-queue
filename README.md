# go-job-queue

A distributed job queue in Go: a gRPC API (enqueue, lease, ack, nack),
replication across 3 nodes with hashicorp/raft, at-least-once delivery with
lease timeouts and idempotency keys, a dead-letter queue after N failures,
persistence with BoltDB or Pebble, Prometheus metrics with a Grafana
dashboard, load and chaos tests, and Docker Compose for a local 3-node
cluster.

## Status

Milestone 3 is done: enqueue replicates across a 3-node Raft cluster,
with leader-only writes. Leases, acks, and nacks are still local to
each node.

## Replication

- Cluster layout: 3 nodes, each running a `cluster.Node` that wraps a
  `queue.Queue` and a hashicorp/raft instance (`v1.7.3`). The nodes
  elect a leader; the other two are followers. A node is configured
  with its server ID, address, and data directory, and bootstraps with
  the list of servers in the cluster.
- How enqueue replicates: the leader assigns the job ID, encodes the
  enqueue as a JSON command, and appends it to the Raft log with
  `raft.Apply`. Once the entry commits, every node's FSM applies it to
  its local queue, so all three nodes store the same job with the same
  ID. The leader waits for the commit (up to 10 seconds) before
  returning the job.
- Followers reject writes: calling `Enqueue` on a follower returns
  `ErrNotLeader`. Only the leader accepts new jobs.
- Raft state on disk: the log and stable store live in a BoltDB file
  (`raft.db`, via `hashicorp/raft-boltdb/v2` v2.3.1) inside the node's
  data directory, with file snapshots alongside it. Tests use the
  library's in-memory stores and transports instead.
- Not built yet: snapshots carry no state, so log compaction is not
  implemented. Lease, ack, and nack are not replicated; they stay
  local to each node. There is no server wiring for the cluster yet,
  so the 3-node cluster exists in tests, not as a runnable deployment.

## Persistence

- Backend: BoltDB (`go.etcd.io/bbolt` v1.4.0), a single embedded
  key/value store. No separate database process is needed.
- Data lives in `queue.db` inside the data directory. By default the
  server uses a `data` directory in the working directory; pass
  `-data <dir>` to use another one.
- Every mutation (enqueue, lease, ack, nack) is written to disk before
  it returns, so a crash loses no acknowledged job.
- A restart resumes the queue: on startup the server reloads all
  persisted jobs from `queue.db`, including lease state, and continues
  with the same FIFO order, idempotency keys, and lease timeouts.

## What is built so far

- `internal/queue`: a thread-safe FIFO queue with `Enqueue`, `Lease`,
  `Ack`, and `Nack`.
  - Idempotency keys: enqueueing the same key twice returns the same job
    and creates no duplicate.
  - At-least-once delivery: a leased job that is not acked before its
    lease expires becomes available for leasing again.
- `internal/cluster`: a Raft-replicated node wrapping the queue.
  - A 3-node cluster elects a leader and replicates every enqueue to
    all nodes through the Raft log.
  - Followers reject writes with `ErrNotLeader`; only the leader
    enqueues.
  - The FSM applies committed enqueue commands to each node's queue,
    so replicas hold the same jobs with the same IDs.
- `cmd/server`: a server entry point that starts the queue and waits for a
  shutdown signal.

## Planned milestones

1. Single-node queue (done)
2. Persistence (done)
3. Raft replication (done)
4. Leases and retries
5. Metrics
6. Load and chaos tests
7. Design writeup

## Run it

Requires Go 1.23 or later.

```sh
go run ./cmd/server
```

## Test it

```sh
go test ./...
```
