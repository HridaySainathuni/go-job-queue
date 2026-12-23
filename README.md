# go-job-queue

[![CI](https://github.com/HridaySainathuni/go-job-queue/actions/workflows/ci.yml/badge.svg)](https://github.com/HridaySainathuni/go-job-queue/actions/workflows/ci.yml)

A job queue in Go: FIFO leasing with lease timeouts, retries with
exponential backoff, a dead-letter queue after N failures, idempotency
keys, BoltDB persistence on every mutation, enqueue replication across
3 nodes with hashicorp/raft, Prometheus metrics, and load and chaos
tests with committed raw results. Delivery is at-least-once. Only
enqueue replicates. Leases, acks, and nacks are local to each node.
A Docker Compose file runs the 3-node cluster with Prometheus and
Grafana. The network surface is minimal HTTP (enqueue, health,
metrics); there is no gRPC API and no lease, ack, or nack endpoint.

The full design, including scope limits and known limitations, is in
[DESIGN.md](DESIGN.md). Design decisions are logged in
[DECISIONS.md](DECISIONS.md).

## Status

Milestone 7 is done: the design writeup is in
[DESIGN.md](DESIGN.md). Load and chaos tests are in `bench/` with raw
results committed, and the results tables are below. The queue
exports Prometheus counters for enqueue, lease, ack, nack,
dead-letter, and lease-expiration events, plus a queue-depth gauge,
served at `/metrics` on port 9090 by default. Leases, acks, and nacks
are still local to each node.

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
  local to each node and have no network endpoint, so a job enqueued
  through the cluster cannot be leased or acked over the network yet.
  `cmd/server` runs one cluster member when given `-node-id`,
  `-raft-addr`, and `-peers`; docker-compose.yml wires up all three.

## Leases and retries

- Lease timeouts: a leased job must be acked before its lease
  expires (default 30 seconds). If the lease expires, the job counts
  as a failed attempt and becomes eligible for leasing again. A
  background sweeper reclaims expired leases; `Lease` also reclaims
  them on the spot.
- Retry backoff: a failed job waits before it can be leased again.
  The delay starts at `RetryBackoff` (default 1 second) and doubles
  after each failed attempt, capped at 1 minute. A nack and an expired
  lease both count as a failed attempt. Attempts are counted per
  lease: each `Lease` increments the job's attempt count.
- Dead-letter queue: after `MaxAttempts` failed attempts (default 3),
  the job moves to a dead-letter queue instead of being re-queued.
  List it with `Queue.ListDeadLetter`, which returns the dead-lettered
  jobs in the order they were dead-lettered, with their final attempt
  count attached. A dead-lettered job leaves the live queue and frees
  its idempotency key, so the same key can be enqueued again. There is
  no API to requeue or purge dead-lettered jobs yet.
- Configuration: set `MaxAttempts` and `RetryBackoff` in
  `queue.Config` when opening the queue. A zero value in either field
  selects the default.
- Persistence: retry and dead-letter state are written to BoltDB on
  every mutation, like the rest of the queue, and survive restarts.

## Metrics

- Endpoint: `cmd/server` serves Prometheus text format at `/metrics`.
  The default address is `:9090`; pass `-metrics-addr` to change it.
- Counters: `jobqueue_jobs_enqueued_total`,
  `jobqueue_jobs_leased_total`, `jobqueue_jobs_acked_total`,
  `jobqueue_jobs_nacked_total`,
  `jobqueue_jobs_dead_lettered_total`, and
  `jobqueue_lease_expirations_total`.
- Depth gauge: `jobqueue_queue_depth` is labelled by `state` with
  `ready`, `leased`, and `dead` series.
- Each queue owns a private Prometheus registry, so tests and
  multiple queues in one process do not collide.
- Dashboard: deploy/grafana/dashboard.json, with a Prometheus
  scrape config in deploy/prometheus/prometheus.yml. See
  deploy/README.md.

## Load and chaos tests

Load test, run Dec 12, 2026. Each worker repeats one iteration for
3 seconds per level: enqueue a 64-byte job with a unique idempotency
key, lease a ready job, and ack it. The queue is a persistent BoltDB
queue in a fresh temp directory per level. The run used Go 1.23.4 on
linux/amd64 with 4 CPUs. Iteration latency is the full
enqueue plus lease plus ack time. Per-operation p50 and p99 values
are in the raw file. Every enqueued job was acked exactly once at
every level, with 0 duplicate acks and 0 jobs left unacked.

| Workers | Jobs completed | Throughput (jobs/s) | Iteration p50 (ms) | Iteration p99 (ms) |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 49,857 | 16,619 | 0.050 | 0.220 |
| 8 | 37,162 | 12,386 | 0.064 | 5.010 |
| 32 | 28,895 | 9,624 | 3.475 | 14.513 |

Throughput falls and tail latency climbs as workers rise. That is
consistent with the current design, where every mutation persists to
BoltDB before it returns and BoltDB allows one writer transaction at
a time. This measures the single-node persistent queue. It does not
measure the Raft-replicated enqueue path or any network API.

Reproduce with `bench/load.sh`. Raw results are in
`bench/results-load.json`. Set `GO` to a specific Go binary if `go`
is not on PATH, for example `GO=/path/to/go sh bench/load.sh`.

Chaos tests, run Dec 11, 2026, on a 3-node cluster. Each scenario
asserts that no job is lost and no job is completed twice. Leases
and acks are local to each node, so exactly-once completion is
counted by draining the leader queue. Every surviving replica is
separately checked to hold each job exactly once. Recovery time has
a different definition per scenario, listed under the table.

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
  partitioned node stayed at 10 jobs and never became leader. Recovery
  is partition heal to the partitioned node holding all 20 jobs.
- Restart mid-lease: 5 jobs were enqueued and 1 was leased and left
  unacked. The queue was closed and reopened on the same BoltDB
  directory. Re-enqueueing the same idempotency key returned the
  original job. Recovery is queue close to the unacked job being
  leased again after its persisted 2 second lease deadline and
  100 ms retry backoff, so most of the 2,121.3 ms is the lease
  deadline itself.

Reproduce with `bench/chaos.sh`, which runs the chaos tests in
`internal/cluster/chaos_test.go`. Raw results are in
`bench/results-chaos.json`.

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
  - Retries and dead-letter queue: a failed job retries with
    exponential backoff, and after `MaxAttempts` failures it moves to
    a dead-letter queue listed by `ListDeadLetter`.
- `internal/cluster`: a Raft-replicated node wrapping the queue.
  - A 3-node cluster elects a leader and replicates every enqueue to
    all nodes through the Raft log.
  - Followers reject writes with `ErrNotLeader`; only the leader
    enqueues.
  - The FSM applies committed enqueue commands to each node's queue,
    so replicas hold the same jobs with the same IDs.
- `internal/metrics`: Prometheus counters and a queue-depth gauge on a
  private registry.
- `cmd/server`: a server entry point that starts the queue, serves
  `/metrics`, `/healthz`, and `POST /enqueue`, and waits for a
  shutdown signal. With cluster flags it also starts a Raft node.
- `docker-compose.yml` and `Dockerfile`: the 3-node cluster plus
  Prometheus and Grafana, with named volumes per node. Validate the
  wiring with `sh deploy/validate-compose.sh`.
- `bench/`: the load harness (`bench/load`, run by `bench/load.sh`),
  the chaos runner (`bench/chaos.sh`), and the committed raw results
  (`bench/results-load.json`, `bench/results-chaos.json`).
- `DESIGN.md`: architecture, Raft scope limits, lease and retry
  semantics, failure modes tested, known limitations, and what
  changes for production.

## Planned milestones

1. Single-node queue (done)
2. Persistence (done)
3. Raft replication (done)
4. Leases and retries (done)
5. Metrics (done)
6. Load and chaos tests (done)
7. Design writeup (done)

## Run it

Single node. Requires Go 1.23 or later.

```sh
go run ./cmd/server
```

## Run the 3-node cluster

Requires Docker with Compose.

```sh
sh deploy/validate-compose.sh   # structural checks, plus docker compose config when Docker is present
docker compose up --build
```

What starts:

- `node1`, `node2`, `node3`: queue nodes. Raft runs on port 7000
  inside the Compose network and is not published to the host. HTTP
  is published as http://localhost:9091, http://localhost:9092, and
  http://localhost:9093. Each node keeps its queue and Raft state in
  its own named volume, so `docker compose down` and a later `up`
  resume the same cluster. `docker compose down -v` wipes it.
- Prometheus at http://localhost:9090, scraping `/metrics` on all
  three nodes with a `node` label per target.
- Grafana at http://localhost:3000 (admin / admin, local defaults;
  change them before exposing it). The Prometheus datasource and the
  Go Job Queue dashboard are provisioned automatically.

Find the leader and enqueue a job. Only the leader accepts enqueues;
a follower answers 409 with the current leader ID and does not
forward the request.

```sh
curl -s localhost:9091/healthz
# {"is_leader":false,"leader":"node2","node_id":"node1","queue_depth":0}

curl -s -X POST localhost:9092/enqueue \
  -d '{"payload":"hello","idempotency_key":"first-job"}'
# {"job_id":"..."}

curl -s localhost:9093/healthz   # queue_depth 1 on every node once replicated
```

Honest limits of this wiring: enqueue is the only replicated
operation and the only job operation exposed over HTTP. There is no
gRPC API. Lease, ack, and nack exist in `internal/queue` but are
local to each node and have no endpoint, so jobs enqueued here sit
ready until that wiring is built. Snapshots still carry no state, so
Raft log compaction is not implemented.

## Test it

```sh
go test ./...
```
