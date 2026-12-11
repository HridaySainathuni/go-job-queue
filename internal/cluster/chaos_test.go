package cluster

// Chaos tests for Milestone 6. Four scenarios: kill the leader, kill a
// follower, partition one node, and restart mid-lease.
//
// Partition method: the Raft transport layer. toxiproxy is not
// installed in this environment and iptables is not permitted, so the
// partition disconnects hashicorp/raft in-memory transports in both
// directions. That drops every Raft RPC to and from the partitioned
// node, which is the same failure Raft sees from a network partition,
// but it does not exercise TCP, proxies, or firewall rules. It is
// labeled transport-layer everywhere it is reported.
//
// Accounting: leases and acks are local to each node (only enqueue is
// replicated), so "completed exactly once" is counted by draining the
// leader's queue and checking every enqueued job ID is acked once.
// Replica correctness is checked separately: every surviving node's
// queue must hold each enqueued job, and its length must equal the
// number of unique idempotency keys enqueued, so no replica stored a
// job twice.
//
// Each test logs one CHAOS_RESULT line with a JSON object; bench/chaos.sh
// runs these tests and assembles the lines into bench/results-chaos.json.

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/hashicorp/raft"

	"github.com/HridaySainathuni/go-job-queue/internal/queue"
)

// chaosResult is the machine-readable outcome of one scenario.
type chaosResult struct {
	Scenario      string  `json:"scenario"`
	Passed        bool    `json:"passed"`
	RecoveryMs    float64 `json:"recovery_ms"`
	RecoveryNote  string  `json:"recovery_definition"`
	JobsEnqueued  int     `json:"jobs_enqueued"`
	JobsCompleted int     `json:"jobs_completed_exactly_once"`
	JobsLost      int     `json:"jobs_lost"`
	DuplicateJobs int     `json:"duplicate_jobs"`
	Partition     string  `json:"partition_method,omitempty"`
	ClusterNodes  int     `json:"cluster_nodes,omitempty"`
	Detail        string  `json:"detail"`
}

func logChaosResult(t *testing.T, r chaosResult) {
	t.Helper()
	data, err := json.Marshal(r)
	if err != nil {
		t.Fatalf("marshal chaos result: %v", err)
	}
	t.Logf("CHAOS_RESULT %s", data)
}

// chaosCluster is a 3-node in-memory-transport cluster for chaos tests.
type chaosCluster struct {
	nodes      []*Node
	transports []*raft.InmemTransport
	addrs      []raft.ServerAddress
	alive      []bool
}

func newChaosCluster(t *testing.T) *chaosCluster {
	t.Helper()
	const count = 3
	c := &chaosCluster{alive: make([]bool, count)}
	for i := 0; i < count; i++ {
		addr, transport := raft.NewInmemTransport(raft.NewInmemAddr())
		c.addrs = append(c.addrs, addr)
		c.transports = append(c.transports, transport)
	}
	for i := range c.transports {
		for j := range c.transports {
			if i != j {
				c.transports[i].Connect(c.addrs[j], c.transports[j])
			}
		}
	}
	servers := make([]raft.Server, count)
	for i := range servers {
		servers[i] = raft.Server{ID: raft.ServerID(fmt.Sprintf("node%d", i+1)), Address: c.addrs[i]}
	}
	for i := 0; i < count; i++ {
		q := queue.New(0)
		node, err := New(Config{
			ID:        servers[i].ID,
			Address:   c.addrs[i],
			Transport: c.transports[i],
			Bootstrap: servers,
		}, q)
		if err != nil {
			t.Fatalf("New node %d: %v", i, err)
		}
		c.nodes = append(c.nodes, node)
		c.alive[i] = true
	}
	t.Cleanup(func() {
		for i, n := range c.nodes {
			if c.alive[i] {
				n.Shutdown()
			}
			n.Queue().Stop()
		}
	})
	return c
}

// kill shuts down node i's Raft instance, as a crashed process would
// stop answering RPCs. Its queue is left as it was at the kill.
func (c *chaosCluster) kill(t *testing.T, i int) {
	t.Helper()
	if err := c.nodes[i].Shutdown(); err != nil {
		t.Fatalf("shutdown node %d: %v", i, err)
	}
	c.alive[i] = false
}

func (c *chaosCluster) leader(t *testing.T) (int, *Node) {
	t.Helper()
	var idx int
	var leader *Node
	waitFor(t, 15*time.Second, "a leader to be elected", func() bool {
		for i, n := range c.nodes {
			if c.alive[i] && n.IsLeader() {
				idx, leader = i, n
				return true
			}
		}
		return false
	})
	return idx, leader
}

func (c *chaosCluster) followers(leaderIdx int) []int {
	var out []int
	for i := range c.nodes {
		if i != leaderIdx && c.alive[i] {
			out = append(out, i)
		}
	}
	return out
}

// enqueueBatch enqueues n jobs with unique idempotency keys through the
// leader and returns them.
func enqueueBatch(t *testing.T, leader *Node, prefix string, n int) []queue.Job {
	t.Helper()
	jobs := make([]queue.Job, 0, n)
	for i := 0; i < n; i++ {
		job, err := leader.Enqueue([]byte(fmt.Sprintf("%s-%d", prefix, i)),
			fmt.Sprintf("%s-key-%d", prefix, i))
		if err != nil {
			t.Fatalf("Enqueue %s-%d: %v", prefix, i, err)
		}
		jobs = append(jobs, job)
	}
	return jobs
}

// waitForJobs waits until every listed node holds every job exactly
// once: present by ID, and queue length equal to the job count.
func waitForJobs(t *testing.T, nodes []*Node, jobs []queue.Job) {
	t.Helper()
	waitFor(t, 15*time.Second, "all jobs to replicate to every surviving node", func() bool {
		for _, n := range nodes {
			if n.Queue().Len() != len(jobs) {
				return false
			}
			for _, job := range jobs {
				if !nodeHasJob(n, job) {
					return false
				}
			}
		}
		return true
	})
}

// drainExactlyOnce leases and acks every job in q, failing unless the
// acked IDs are exactly the enqueued IDs, each once. It returns the
// number completed.
func drainExactlyOnce(t *testing.T, q *queue.Queue, jobs []queue.Job) int {
	t.Helper()
	want := make(map[string]bool, len(jobs))
	for _, job := range jobs {
		want[job.ID] = true
	}
	acked := make(map[string]bool, len(jobs))
	for {
		job, leaseID, ok := q.Lease()
		if !ok {
			break
		}
		if !want[job.ID] {
			t.Fatalf("leased job %s that was never enqueued", job.ID)
		}
		if acked[job.ID] {
			t.Fatalf("job %s completed twice", job.ID)
		}
		if err := q.Ack(leaseID); err != nil {
			t.Fatalf("Ack %s: %v", job.ID, err)
		}
		acked[job.ID] = true
	}
	if len(acked) != len(jobs) {
		t.Fatalf("completed %d of %d enqueued jobs; %d lost", len(acked), len(jobs), len(jobs)-len(acked))
	}
	if q.Len() != 0 {
		t.Fatalf("queue holds %d jobs after drain, want 0", q.Len())
	}
	return len(acked)
}

func TestChaosKillLeader(t *testing.T) {
	c := newChaosCluster(t)
	leaderIdx, leader := c.leader(t)

	jobs := enqueueBatch(t, leader, "kill-leader-before", 10)
	waitForJobs(t, c.nodes, jobs)

	start := time.Now()
	c.kill(t, leaderIdx)

	// Recovery: a survivor is elected and an enqueue through it commits.
	_, newLeader := c.leader(t)
	if newLeader == leader {
		t.Fatal("killed leader is still leader")
	}
	jobs = append(jobs, enqueueBatch(t, newLeader, "kill-leader-after", 10)...)
	recovery := time.Since(start)

	survivors := []*Node{}
	for i, n := range c.nodes {
		if c.alive[i] {
			survivors = append(survivors, n)
		}
	}
	waitForJobs(t, survivors, jobs)
	completed := drainExactlyOnce(t, newLeader.Queue(), jobs)

	logChaosResult(t, chaosResult{
		Scenario:      "kill_leader",
		Passed:        true,
		RecoveryMs:    float64(recovery) / float64(time.Millisecond),
		RecoveryNote:  "leader shutdown start to first post-kill batch of 10 enqueues committed on the new leader",
		JobsEnqueued:  len(jobs),
		JobsCompleted: completed,
		ClusterNodes:  3,
		Detail:        "10 jobs enqueued before the kill and 10 after; both survivors held all 20; drained from new leader exactly once",
	})
}

func TestChaosKillFollower(t *testing.T) {
	c := newChaosCluster(t)
	leaderIdx, leader := c.leader(t)

	jobs := enqueueBatch(t, leader, "kill-follower-before", 10)
	waitForJobs(t, c.nodes, jobs)

	victim := c.followers(leaderIdx)[0]
	start := time.Now()
	c.kill(t, victim)

	// Recovery: the leader keeps accepting enqueues with one follower
	// down (2 of 3 is still a majority). No re-election is needed.
	jobs = append(jobs, enqueueBatch(t, leader, "kill-follower-after", 10)...)
	recovery := time.Since(start)
	if !leader.IsLeader() {
		t.Fatal("leader lost leadership after follower kill")
	}

	survivors := []*Node{}
	for i, n := range c.nodes {
		if c.alive[i] {
			survivors = append(survivors, n)
		}
	}
	waitForJobs(t, survivors, jobs)
	completed := drainExactlyOnce(t, leader.Queue(), jobs)

	logChaosResult(t, chaosResult{
		Scenario:      "kill_follower",
		Passed:        true,
		RecoveryMs:    float64(recovery) / float64(time.Millisecond),
		RecoveryNote:  "follower shutdown start to post-kill batch of 10 enqueues committed on the unchanged leader; no disruption expected",
		JobsEnqueued:  len(jobs),
		JobsCompleted: completed,
		ClusterNodes:  3,
		Detail:        "leader unchanged; 10 jobs before and 10 after the kill; both survivors held all 20; drained from leader exactly once",
	})
}

func TestChaosPartitionOneNode(t *testing.T) {
	c := newChaosCluster(t)
	leaderIdx, leader := c.leader(t)

	jobs := enqueueBatch(t, leader, "partition-before", 10)
	waitForJobs(t, c.nodes, jobs)

	// Partition one follower at the Raft transport layer: disconnect
	// its in-memory transport from both peers in both directions, so
	// no Raft RPC crosses the partition either way.
	victim := c.followers(leaderIdx)[0]
	other := c.followers(leaderIdx)[1]
	for i := range c.nodes {
		if i != victim {
			c.transports[i].Disconnect(c.addrs[victim])
			c.transports[victim].Disconnect(c.addrs[i])
		}
	}

	// The majority side (leader + other follower) keeps working.
	jobs = append(jobs, enqueueBatch(t, leader, "partition-during", 10)...)
	waitForJobs(t, []*Node{leader, c.nodes[other]}, jobs)
	if got := c.nodes[victim].Queue().Len(); got != 10 {
		t.Fatalf("partitioned node holds %d jobs during partition, want the 10 from before it", got)
	}
	if !leader.IsLeader() {
		t.Fatal("majority-side leader lost leadership during partition")
	}

	// Hold the partition past the 1s heartbeat/election timeouts so
	// the isolated node times out and tries to elect itself (it cannot
	// win without a majority) before the heal.
	time.Sleep(2500 * time.Millisecond)
	if got := c.nodes[victim].Queue().Len(); got != 10 {
		t.Fatalf("partitioned node holds %d jobs after 2.5s partitioned, want 10", got)
	}
	if c.nodes[victim].IsLeader() {
		t.Fatal("partitioned node elected itself leader without a majority")
	}
	if !leader.IsLeader() {
		t.Fatal("majority-side leader lost leadership while partition was held")
	}

	// Heal and measure catch-up: reconnect every transport pair.
	healStart := time.Now()
	for i := range c.nodes {
		if i != victim {
			c.transports[i].Connect(c.addrs[victim], c.transports[victim])
			c.transports[victim].Connect(c.addrs[i], c.transports[i])
		}
	}
	waitForJobs(t, c.nodes, jobs)
	recovery := time.Since(healStart)

	// The healed node may have forced a re-election with its higher
	// term; whoever leads now drains the queue.
	_, currentLeader := c.leader(t)
	completed := drainExactlyOnce(t, currentLeader.Queue(), jobs)

	logChaosResult(t, chaosResult{
		Scenario:      "partition_one_node",
		Passed:        true,
		RecoveryMs:    float64(recovery) / float64(time.Millisecond),
		RecoveryNote:  "partition heal (transports reconnected) to partitioned node holding all 20 jobs",
		JobsEnqueued:  len(jobs),
		JobsCompleted: completed,
		Partition:     "raft transport layer (hashicorp/raft in-memory transport disconnect, both directions); not toxiproxy, not iptables",
		ClusterNodes:  3,
		Detail:        "majority side enqueued 10 more jobs during the partition; partition held 2.5s past the 1s election timeout, partitioned node stayed at 10 and never became leader, then caught up to all 20 after heal; drained exactly once",
	})
}

func TestChaosRestartMidLease(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "queue")
	cfg := queue.Config{
		LeaseTimeout: 2 * time.Second,
		MaxAttempts:  3,
		RetryBackoff: 100 * time.Millisecond,
	}

	q, err := queue.OpenWithConfig(dir, cfg)
	if err != nil {
		t.Fatalf("OpenWithConfig: %v", err)
	}
	var jobs []queue.Job
	for i := 0; i < 5; i++ {
		jobs = append(jobs, q.Enqueue([]byte(fmt.Sprintf("restart-%d", i)),
			fmt.Sprintf("restart-key-%d", i)))
	}
	leased, _, ok := q.Lease()
	if !ok {
		t.Fatal("Lease returned no job")
	}

	// Restart with the lease unacked: close and reopen on the same
	// BoltDB directory, as a crashed server coming back would.
	start := time.Now()
	if err := q.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	q, err = queue.OpenWithConfig(dir, cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer q.Close()

	if q.Len() != len(jobs) {
		t.Fatalf("queue holds %d jobs after restart, want %d", q.Len(), len(jobs))
	}
	// Idempotency keys survive the restart: re-enqueueing a key
	// returns the original job and creates no duplicate.
	again := q.Enqueue([]byte("restart-1"), "restart-key-1")
	if again.ID != jobs[1].ID {
		t.Fatalf("re-enqueue after restart returned job %s, want original %s", again.ID, jobs[1].ID)
	}
	if q.Len() != len(jobs) {
		t.Fatalf("duplicate created after restart: %d jobs, want %d", q.Len(), len(jobs))
	}

	// Complete every ready job; the leased one is not ready until its
	// persisted lease deadline passes and the retry backoff elapses.
	completed := 0
	for {
		job, leaseID, ok := q.Lease()
		if !ok {
			break
		}
		if job.ID == leased.ID {
			t.Fatal("leased job was re-leased before its lease expired")
		}
		if err := q.Ack(leaseID); err != nil {
			t.Fatalf("Ack %s: %v", job.ID, err)
		}
		completed++
	}
	if completed != len(jobs)-1 {
		t.Fatalf("completed %d ready jobs after restart, want %d", completed, len(jobs)-1)
	}

	// Poll until the unacked job becomes available again.
	var recovery time.Duration
	waitFor(t, 15*time.Second, "the mid-lease job to become available after restart and lease expiry", func() bool {
		job, leaseID, ok := q.Lease()
		if !ok {
			return false
		}
		if job.ID != leased.ID {
			t.Fatalf("leased unexpected job %s while waiting for %s", job.ID, leased.ID)
		}
		if err := q.Ack(leaseID); err != nil {
			t.Fatalf("Ack %s: %v", job.ID, err)
		}
		completed++
		recovery = time.Since(start)
		return true
	})
	if completed != len(jobs) || q.Len() != 0 {
		t.Fatalf("completed %d of %d jobs, %d left in queue", completed, len(jobs), q.Len())
	}

	logChaosResult(t, chaosResult{
		Scenario:      "restart_mid_lease",
		Passed:        true,
		RecoveryMs:    float64(recovery) / float64(time.Millisecond),
		RecoveryNote:  "queue close (restart start) to the unacked leased job being leased again after its persisted 2s lease deadline and 100ms retry backoff",
		JobsEnqueued:  len(jobs),
		JobsCompleted: completed,
		Detail:        "5 jobs enqueued, 1 leased unacked, queue closed and reopened on the same BoltDB directory; idempotency key re-enqueue returned the original job; all 5 completed exactly once",
	})
}
