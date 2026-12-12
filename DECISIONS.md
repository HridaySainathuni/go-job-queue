# Decisions

A log of design decisions for go-job-queue. Newest first.

## 2026-12-12: Load and chaos test design and limits (Milestone 6)

- Choice: the load test drives the single-node persistent BoltDB
  queue directly from Go. Each worker repeats enqueue, lease, and ack
  for 3 seconds at 1, 8, and 32 workers, with a 64-byte payload and a
  fresh temp directory per level. The harness records every enqueued
  job ID and every acked job ID and fails unless each job is acked
  exactly once. `bench/load.sh` reproduces the run and writes
  `bench/results-load.json`. The chaos tests run a 3-node cluster in
  `internal/cluster/chaos_test.go`. Kill leader and kill follower shut
  a node down in process. Partition one node disconnects that node at
  the Raft transport layer in both directions. Restart mid-lease
  closes and reopens a queue on the same BoltDB directory with one
  leased job left unacked. `bench/chaos.sh` reproduces the run and
  writes `bench/results-chaos.json`.
- Partition method actually used: the hashicorp/raft in-memory
  transport disconnect, in both directions. It is not toxiproxy and
  not iptables. The tests run in one process with in-memory Raft
  stores and transports, so there is no real network, no separate
  process to kill with a signal, and no disk failure.
- Why this design: it exercises the real queue, BoltDB persistence,
  and Raft election and replication code paths with no new
  infrastructure, and every README number comes from a committed raw
  results file that a bench script regenerates. Exactly-once
  accounting in the load harness catches lost and duplicated jobs
  under concurrency, not just slow ones. In the chaos tests, each
  surviving replica is checked to hold each job exactly once, and
  completion is counted by draining the leader queue.
- What the results showed: load throughput fell from 16,619 jobs/s at
  1 worker to 12,386 jobs/s at 8 workers and 9,624 jobs/s at
  32 workers, while iteration p99 rose from 0.220 ms to 5.010 ms and
  14.513 ms. That is consistent with persist-on-every-mutation plus
  BoltDB single-writer transactions serializing workers. All four
  chaos scenarios passed with no job lost and none completed twice.
  No bugs were found in the queue by these tests.
- Limits accepted: the load test does not measure the
  Raft-replicated enqueue path, a network API, larger payloads, or
  longer sustained runs. Three seconds per level on one 4-CPU machine
  is a baseline, not a capacity claim. Leases and acks are local to
  each node, so chaos completion is counted on the leader only.
  Restart mid-lease recovery includes the persisted 2 second lease
  deadline and 100 ms retry backoff, so it mostly measures the lease
  timeout, not restart speed. Chaos job counts are small (20, 20, 20,
  and 5) and the committed file is one run per scenario. A real
  network partition tool such as toxiproxy, process-level kills, and
  replicated lease and ack state are later work, and Relay's final
  benchmark needs them.

## 2026-12-09: Prometheus metrics on a private registry (Milestone 5)

- Choice: queue operations update Prometheus counters for enqueue,
  lease, ack, nack, dead-letter, and lease expiration events. A
  `jobqueue_queue_depth` gauge reports ready, leased, and dead jobs.
  `cmd/server` serves the registry at `/metrics`, on `:9090` by
  default and configurable with `-metrics-addr`.
- Alternatives considered: hand-written counters with a custom text
  endpoint; OpenTelemetry metrics; and registering everything on the
  Prometheus default registry.
- Why Prometheus: it is the standard scrape format for Go services,
  so the queue works with existing Prometheus and Grafana setups
  without a custom exporter. A private registry per queue avoids
  duplicate-registration panics when tests or multiple queues run in
  one process. Hand-written counters would still need correct text
  exposition and label handling. OpenTelemetry is a larger dependency
  than this milestone needs.
- Scope accepted: counters are process-local and reset on restart,
  which matches normal Prometheus counter semantics. No Grafana
  dashboard ships yet; the scrape endpoint is the deliverable here.

## 2026-12-05: Retry design: exponential backoff, attempt counting (Milestone 4)

- Choice: a failed job waits out a retry backoff before it can be
  leased again. The delay starts at `RetryBackoff` (default 1s) and
  doubles after each failed attempt, capped at 1 minute. Attempts are
  counted per lease: `Lease` increments `Job.Attempts`, so a nack and
  an expired lease each count as one failed attempt. The default
  `MaxAttempts` is 3. Both settings live in `queue.Config` and a zero
  value in either field selects the default.
- Alternatives considered: retrying immediately with no delay; a fixed
  delay on every retry; counting attempts only on nack and treating a
  lease timeout as a free retry; and unlimited retries with no cap.
- Why exponential backoff: a job that fails is usually failing for a
  reason that will not clear in milliseconds, so an immediate retry
  burns worker time on the same failure and can crowd out healthy
  jobs. Doubling the delay gives a transient fault time to clear while
  keeping the first retry fast. The 1-minute cap bounds the wait so a
  persistently failing job still gets retried on a sane schedule
  instead of backing off for hours. Counting both nacks and lease
  timeouts as attempts keeps one rule for "the worker did not finish
  this job": a worker that crashes mid-job and one that reports
  failure are the same failure from the queue's point of view, so
  treating them differently would let a crashing worker retry forever
  while a honest nack is capped. A fixed delay was rejected because it
  cannot distinguish a first failure from a fifth. Unlimited retries
  were rejected because a job that can never succeed would hold its
  place in the queue forever; that case belongs in the dead-letter
  queue instead.
- Scope accepted: there is no jitter on the backoff and no per-job
  retry policy. Leases stay local to each node, so retry state is not
  replicated; that follows the Milestone 3 scope.

## 2026-12-05: Dead-letter queue after MaxAttempts failures (Milestone 4)

- Choice: when a failed job has used up its attempts
  (`Attempts >= MaxAttempts`), it moves to a dead-letter queue
  instead of being re-queued. Dead-lettered jobs are listed with
  `Queue.ListDeadLetter`, which returns them in the order they were
  dead-lettered, with their final attempt count attached. A
  dead-lettered job leaves the live queue and frees its idempotency
  key, so the same key can be enqueued again. Dead-letter state is
  persisted in BoltDB alongside the live jobs and survives restarts.
- Alternatives considered: deleting the job outright after its last
  failure; keeping it in the live queue with an ever-growing backoff;
  retrying it forever; and moving it to a separate BoltDB bucket or
  file.
- Why a dead-letter queue: deleting the job would destroy the only
  record of work that never completed, and the operator would have no
  way to find out what failed or to retry it by hand. Keeping it in
  the live queue would keep a job that has already failed N times in
  the retry loop, where it competes with jobs that can still succeed.
  Listing in dead-letter order gives the operator a simple audit
  trail: the oldest failures first, with the attempt count showing how
  many times each was tried. Freeing the idempotency key matters
  because a dead-lettered job is done as far as the queue is
  concerned; the caller should be able to submit the same work again
  without the queue returning the dead job. Persisting the dead-letter
  list with the same store and the same write-on-mutation rule as the
  live queue means a crash cannot lose the failure record either.
- Scope accepted: there is no API to requeue a dead-lettered job or
  to purge the dead-letter queue yet. The operator reads the list and
  decides what to do with each job; requeue and purge land in a later
  milestone.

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
