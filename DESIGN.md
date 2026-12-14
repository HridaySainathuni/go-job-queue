# go-job-queue design

This document describes the system as built and tested through
Milestone 7. It is not a roadmap. Where a feature does not exist yet,
the document says so. Numbers come from the raw results in `bench/`.
Design choices and the alternatives considered for each milestone are
logged in `DECISIONS.md`.

## Scope

go-job-queue is a job queue in Go with three working pieces:

- A single-node queue with FIFO leasing, lease timeouts, retries with
  exponential backoff, a dead-letter queue, idempotency keys, and
  BoltDB persistence on every mutation.
- A Raft-replicated enqueue path across 3 nodes, built on
  hashicorp/raft. Only enqueue replicates. Lease, ack, and nack stay
  local to each node.
- Prometheus metrics, served by the single-node server binary at
  `/metrics`.

What does not exist yet: there is no network API for enqueue, lease,
ack, or nack (no gRPC or HTTP job API), no Docker Compose deployment,
and no Grafana dashboard. The cluster code in `internal/cluster` is
exercised by tests. It is not wired into `cmd/server`, which runs a
single persistent queue and serves metrics. The runnable interfaces
today are the Go packages, the tests, and the bench harnesses.

## Architecture

```
                +------------------- node -------------------+
  caller -----> | cluster.Node                               |
  (Go code,     |   Enqueue: leader only, Raft Apply         |
   tests,       |        |                                   |
   bench)       |        v                                   |
                |   hashicorp/raft ---- Raft log (raft.db)   |
                |        |  committed entries                |
                |        v                                   |
                |   fsm.Apply -> queue.EnqueueApplied        |
                |                                            |
                |   queue.Queue                              |
                |     Enqueue / Lease / Ack / Nack (local)   |
                |     in-memory indexes + BoltDB (queue.db)  |
                |     background lease sweeper               |
                |        |                                   |
                |        v                                   |
                |   metrics.Metrics (private registry)       |
                +--------------------------------------------+
                     ^  Raft RPCs to the other 2 nodes
```

Components:

| Package | Responsibility |
| --- | --- |
| `internal/queue` | The queue itself: job state, FIFO order, leases, retries, dead-letter queue, idempotency, BoltDB persistence (`store.go`), and metrics updates. |
| `internal/cluster` | One Raft node wrapping a queue. Replicates enqueue commands through the Raft log and applies them to the local queue through the FSM. |
| `internal/metrics` | Prometheus counters and the queue-depth gauge on a private registry, plus the HTTP handler for `/metrics`. |
| `cmd/server` | Single-node entry point. Opens a persistent queue, serves `/metrics`, and waits for SIGINT or SIGTERM. It does not start a cluster node. |
| `bench/` | Load harness (`bench/load`, run by `bench/load.sh`), chaos runner (`bench/chaos.sh`), and the committed raw results. |

The queue is the core. The cluster layer is a thin wrapper that turns
one operation, enqueue, into a replicated log command. Everything
else a worker does happens directly on the local queue.

## Job model and lifecycle

A `queue.Job` has four fields: `ID`, `IdempotencyKey`, `Payload`
(opaque bytes), and `Attempts` (how many times the job has been
leased). Job IDs and lease IDs are 128-bit random values, hex encoded.

A live job is in one of three states:

1. Ready: waiting in the FIFO ready list. A job waiting out retry
   backoff is a variant of this state. It is not in the ready list
   until its backoff elapses.
2. Leased: handed to a worker under a lease ID with a deadline.
3. Gone: acked jobs are deleted. Jobs that exhaust their attempts
   move to the dead-letter queue, which is a separate list, not a
   live state.

Transitions:

- `Enqueue` adds a ready job at the back of the FIFO list.
- `Lease` takes the oldest ready job, increments `Attempts`, and
  returns the job with a fresh lease ID. It returns `ok=false` when
  no job is ready. There is no blocking wait and no priority.
- `Ack(leaseID)` deletes the job. An unknown lease ID returns
  `ErrNotFound`.
- `Nack(leaseID)` records a failed attempt. An unknown lease ID
  returns `ErrNotFound`.
- Lease expiry records a failed attempt, the same as a nack.
- A failed attempt either schedules a retry after backoff or, when
  attempts are exhausted, moves the job to the dead-letter queue.

All queue operations hold one mutex for the whole operation,
including the BoltDB write. That makes the state transitions easy to
reason about and sets the concurrency ceiling discussed under
Performance.

## Lease, retry, and dead-letter semantics

Defaults, set through `queue.Config` with zero values selecting the
default:

| Setting | Default | Meaning |
| --- | --- | --- |
| `LeaseTimeout` | 30 s | How long a lease lasts before the job counts as a failed attempt. |
| `MaxAttempts` | 3 | Failed attempts after which a job is dead-lettered. |
| `RetryBackoff` | 1 s | Base retry delay. It doubles after each failed attempt, capped at 1 minute. |

Semantics that follow from the code:

- Attempts are counted per lease. `Lease` increments `Attempts`, so a
  nack and a lease timeout each consume one attempt. A worker that
  crashes mid-job and a worker that reports failure are the same
  failure from the queue's point of view.
- Backoff after attempt N is `RetryBackoff * 2^(N-1)`, capped at
  1 minute. With defaults, the first failure waits 1 s and the second
  waits 2 s. The third failure dead-letters instead of waiting. There
  is no jitter and no per-job retry policy.
- Expired leases are reclaimed in two places: a background sweeper
  that ticks every `LeaseTimeout/2` (minimum 10 ms), and at the start
  of every `Lease` call. The sweeper also promotes jobs whose backoff
  has elapsed back to the ready list, in the order they failed.
- `Ack` and `Nack` do not check the deadline themselves. If the lease
  deadline passes but nothing has reclaimed the lease yet, a late ack
  still succeeds. Once the lease is reclaimed, the old lease ID is
  invalid and ack or nack returns `ErrNotFound`. Delivery is
  therefore at-least-once: a job can be leased again while the first
  worker is still running it, and both workers can finish. The queue
  does not prevent duplicate execution. Callers that need
  exactly-once side effects must deduplicate on their side, for
  example with the idempotency key.
- Retried jobs rejoin the back of the ready list. FIFO order holds
  for first delivery. It does not hold across retries.
- `ListDeadLetter` returns dead-lettered jobs in the order they were
  dead-lettered, with their final attempt count. There is no API to
  requeue or purge a dead-lettered job.

## Idempotency

- `Enqueue` with a non-empty idempotency key deduplicates while the
  job is live: a second enqueue with the same key returns the
  existing job and creates no duplicate. An empty key means no
  deduplication.
- The key is freed when the job is acked or dead-lettered. After
  that, the same key can be enqueued again as a new job. The
  deduplication window is the life of the job, not forever.
- `EnqueueApplied`, the path the Raft FSM uses, deduplicates by
  idempotency key and by job ID. Replaying the same log command
  therefore stores the job once.
- Known defect in the cluster path: `cluster.Node.Enqueue` generates
  a fresh job ID, appends the command, and returns that job without
  checking what the FSM applied. If the idempotency key already
  exists, every replica keeps the original job, but the caller
  receives the new, unstored job ID. Single-node `Enqueue` returns
  the existing job correctly. The cluster return value on a duplicate
  key is wrong today and needs a fix before anything depends on it.

## Persistence

- Backend: BoltDB (`go.etcd.io/bbolt` v1.4.0), one embedded file,
  `queue.db`, in the data directory. One bucket, `jobs`, keyed by job
  ID. Each record is JSON: the job fields, state (`pending`,
  `leased`, or `dead`), lease ID and deadline, retry `NotBefore`
  time, and a `ReadySeq` number that preserves FIFO order.
- Every mutation writes the affected record in a BoltDB transaction
  before the call returns. Ack deletes the record. There is no
  write-behind and no periodic snapshot, so a crash loses no
  acknowledged mutation. The cost is one disk transaction per
  operation, serialized by the queue mutex and by BoltDB's single
  writer.
- A failed persist panics. The in-memory state has already changed at
  that point, so the process cannot continue safely. This is a
  deliberate fail-stop choice for a queue that promises durability,
  but it means a disk error takes the process down instead of
  returning an error to the caller.
- On startup, `Open` reloads all records and rebuilds the in-memory
  indexes. Ready jobs resume in stored FIFO order. A lease that
  expired while the server was down counts as a failed attempt: the
  job waits out backoff from the restart time, or dead-letters if its
  attempts are exhausted. A lease still within its deadline stays
  leased under its original lease ID. Dead-lettered jobs reload into
  the dead-letter list, but their order after a restart follows
  BoltDB key order (job ID), not the original dead-letter order,
  because the stored record carries no dead-letter sequence number.
- An in-memory queue (`queue.New`) skips all of this. Tests and the
  chaos cluster use in-memory queues. The load test and `cmd/server`
  use persistent queues.

Tradeoff summary: persist-on-every-mutation buys a simple durability
guarantee (no acknowledged job is lost) at the price of write
throughput. The load numbers below show that price. Batching or
group commit would raise throughput and weaken the guarantee to a
bounded loss window. That trade has not been made.

## Raft usage and scope limits

Consensus is `github.com/hashicorp/raft` v1.7.3. The Raft log and
stable store live in a BoltDB file, `raft.db`, via
`github.com/hashicorp/raft-boltdb/v2` v2.3.1, with file snapshots
alongside it (2 retained). Tests substitute the library's in-memory
stores and in-memory transports. Without a supplied transport, a node
uses a TCP transport bound to its configured address. Raft timing
uses the library defaults, including a 1 second election timeout.
Nothing is tuned.

How enqueue replicates:

1. Only the leader accepts writes. `Enqueue` on a follower returns
   `ErrNotLeader`. There is no forwarding to the leader.
2. The leader assigns the job ID, encodes the enqueue as a JSON
   command (`{"op": "enqueue", "job": ...}`), and appends it with
   `raft.Apply`, waiting up to 10 seconds for commit.
3. Each node's FSM applies the committed command with
   `Queue.EnqueueApplied`, so all replicas store the same job with
   the same ID, in log order.

Scope limits, stated plainly:

- Only enqueue replicates. Lease, ack, nack, retry, and dead-letter
  state are local to each node. Replicas agree on which jobs exist.
  They do not agree on which jobs are leased, done, or dead. The same
  job can be leased on two nodes at once, and acking it on one node
  leaves it live on the others. The cluster today proves replicated
  intake, not replicated consumption.
- Snapshots carry no state. `fsm.Snapshot` returns an empty snapshot
  and `fsm.Restore` discards what it receives. Log compaction is
  therefore not safe to rely on: a snapshot does not capture the
  queue, and a new or lagging node cannot catch up from one. The log
  must be retained for replicas to converge.
- Because ack and dead-letter state are not in the log, replaying the
  enqueue log against a queue that already consumed jobs would
  re-add acked and dead-lettered jobs as ready. `EnqueueApplied`
  deduplicates jobs that are still live, but an acked job is gone
  from the queue, so nothing deduplicates its replay. This restart
  path is not tested and must be fixed, by replicating consumption
  or by real snapshots, before the cluster is wired into a server.
- Membership is bootstrap-only. A node is configured with its ID,
  address, data directory, and the bootstrap server list. There is no
  join, leave, or membership-change API.
- There is no authentication or TLS on the Raft transport, and no
  client-facing API at all. Nothing here is safe to expose on an
  untrusted network.

## Metrics

Each queue owns a private Prometheus registry, so tests and multiple
queues in one process do not collide. `cmd/server` serves it at
`/metrics`, on `:9090` by default, configurable with `-metrics-addr`.

Counters, all process-local and reset on restart:

- `jobqueue_jobs_enqueued_total`
- `jobqueue_jobs_leased_total`
- `jobqueue_jobs_acked_total`
- `jobqueue_jobs_nacked_total`
- `jobqueue_jobs_dead_lettered_total`
- `jobqueue_lease_expirations_total`

Gauge: `jobqueue_queue_depth`, labelled by `state` with `ready`,
`leased`, and `dead` series. One gap: a job waiting out retry
backoff is counted in none of the three series, so depth understates
the live job count while retries are pending.

There are no latency histograms, no Raft metrics (leader state, log
index, replication lag), and no Grafana dashboard. The scrape
endpoint is the deliverable so far.

## Performance

Load test, run Dec 12, 2026, raw results in
`bench/results-load.json`, reproduced by `bench/load.sh`. Each worker
repeats one iteration for 3 seconds per level: enqueue a 64-byte job
with a unique idempotency key, lease a ready job, and ack it. The
queue is a persistent BoltDB queue in a fresh temp directory per
level. Go 1.23.4 on linux/amd64 with 4 CPUs. Iteration latency is the
full enqueue plus lease plus ack time. Per-operation p50 and p99
values are in the raw file. Every enqueued job was acked exactly once
at every level, with 0 duplicate acks and 0 jobs left unacked.

| Workers | Jobs completed | Throughput (jobs/s) | Iteration p50 (ms) | Iteration p99 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 49,857 | 16,619 | 0.050 | 0.220 |
| 8 | 37,162 | 12,386 | 0.064 | 5.010 |
| 32 | 28,895 | 9,624 | 3.475 | 14.513 |

Throughput falls and tail latency climbs as workers rise. The design
explains the shape: every operation holds the queue mutex across a
BoltDB write transaction, and BoltDB allows one writer at a time, so
added workers queue behind each other instead of adding throughput.
This measures the single-node persistent queue only. It does not
measure the Raft-replicated enqueue path, any network API, larger
payloads, or longer sustained runs. Three seconds per level on one
machine is a baseline, not a capacity claim.

## Failure modes tested

Chaos tests, run Dec 11, 2026, on a 3-node cluster, raw results in
`bench/results-chaos.json`, reproduced by `bench/chaos.sh`, which
runs the tests in `internal/cluster/chaos_test.go`. Each scenario
asserts that no job is lost and no job is completed twice. Because
leases and acks are local, exactly-once completion is counted by
draining the leader queue. Every surviving replica is separately
checked to hold each job exactly once. Recovery time has a different
definition per scenario, listed under the table.

| Scenario | Result | Recovery (ms) | Jobs enqueued | Completed exactly once | Lost | Duplicates |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Kill leader | Pass | 1,916.6 | 20 | 20 | 0 | 0 |
| Kill follower | Pass | 1.0 | 20 | 20 | 0 | 0 |
| Partition one node | Pass | 482.8 | 20 | 20 | 0 | 0 |
| Restart mid-lease | Pass | 2,121.3 | 5 | 5 | 0 | 0 |

- Kill leader: recovery is leader shutdown start to the first
  post-kill batch of 10 enqueues committed on the new leader. 10 jobs
  were enqueued before the kill and 10 after. Both survivors held
  all 20.
- Kill follower: recovery is follower shutdown start to a post-kill
  batch of 10 enqueues committed on the unchanged leader. No
  disruption is expected, and the leader did not change.
- Partition one node: the partition disconnects one node at the Raft
  transport layer in both directions, using the hashicorp/raft
  in-memory transport. It is not toxiproxy and not iptables. The
  majority side enqueued 10 more jobs during the partition. The
  partition held 2.5 seconds past the 1 second election timeout. The
  partitioned node stayed at 10 jobs and never became leader.
  Recovery is partition heal to the partitioned node holding all 20
  jobs.
- Restart mid-lease: 5 jobs were enqueued and 1 was leased and left
  unacked. The queue was closed and reopened on the same BoltDB
  directory. Re-enqueueing the same idempotency key returned the
  original job. Recovery is queue close to the unacked job being
  leased again after its persisted 2 second lease deadline and
  100 ms retry backoff, so most of the 2,121.3 ms is the lease
  deadline itself.

Limits of this evidence: the cluster runs in one process with
in-memory Raft stores, in-memory transports, and in-memory queues.
Kills are in-process Raft shutdowns, not process kills. There is no
real network, no disk failure, and no clock skew. Job counts are
small (20, 20, 20, and 5) and the committed file is one run per
scenario. Restart mid-lease tests the single-node persistent queue,
not a Raft node restart.

Unit and integration tests cover the rest of the behavior described
here: enqueue/lease/ack/nack round trips, duplicate idempotency keys,
lease timeout requeue with and without backoff, dead-lettering by
nack and by timeout, persistence across restart (including acked jobs
not resurrecting in the single-node queue and ready order surviving),
metrics counters, single-node and 3-node enqueue replication, and the
load harness accounting. Run them with `go test ./...`.

## Known limitations

1. Consumption is not replicated. Lease, ack, nack, retry, and
   dead-letter state are per-node, so replicas diverge once workers
   start consuming. Duplicate execution across nodes is possible.
2. Snapshots are empty. No log compaction, no snapshot catch-up for
   new or lagging nodes, and log replay can resurrect consumed jobs
   as described above.
3. `cluster.Node.Enqueue` returns an unstored job ID on a duplicate
   idempotency key.
4. No client API, no server wiring for the cluster, no membership
   changes, no auth or TLS. The 3-node cluster exists in tests, not
   as a deployment.
5. At-least-once delivery only. A slow worker and its replacement can
   both execute the same job. Exactly-once side effects are the
   caller's problem.
6. One mutex plus one BoltDB writer serialize all mutations.
   Throughput drops as concurrency rises. There is no batching,
   group commit, or sharding.
7. Persist failures panic instead of returning errors.
8. The depth gauge does not count jobs waiting out retry backoff.
   Dead-letter order is not preserved across a restart. There is no
   dead-letter requeue or purge.
9. No payload size limit, no job priorities, no delayed jobs beyond
   retry backoff, no blocking lease, and no per-job retry policy or
   backoff jitter.
10. Metrics cover queue events only. No latency histograms, no Raft
    state, no dashboard or alerts.

## What changes for production

In rough dependency order:

1. Replicate consumption. Lease, ack, and nack become Raft log
   commands, or consumption is pinned to one node with a defined
   failover story. Without this, the cluster cannot promise that a
   completed job stays completed.
2. Real snapshots. Serialize queue state in `Snapshot`, restore it in
   `Restore`, then enable log compaction and test a fresh node
   catching up from a snapshot. This also closes the replay
   resurrection hole.
3. Fix the duplicate-key return value in `cluster.Node.Enqueue` by
   returning the job the FSM applied, and add a test for it.
4. Wire the cluster into `cmd/server` behind a real client API with
   authentication and TLS, plus membership join and leave. Add
   Docker Compose for a local 3-node cluster so the deployment shape
   is testable.
5. Decide the durability and throughput trade explicitly. If
   persist-on-every-mutation is too slow, add group commit with a
   stated loss window, and measure the Raft enqueue path under load,
   not just the single-node queue.
6. Return persist errors instead of panicking, add a dead-letter
   sequence number and requeue/purge operations, count backoff jobs
   in the depth gauge, and add backoff jitter.
7. Add latency histograms and Raft metrics, ship a Grafana dashboard,
   and alert on dead-letter growth and lease expirations.
8. Harden the failure evidence: process-level kills, a real network
   partition tool such as toxiproxy, disk-full and slow-disk cases,
   larger job counts, and repeated runs instead of one run per
   scenario.
