// Command load measures sustained enqueue/lease/ack throughput and
// latency against a persistent (BoltDB-backed) queue at several worker
// concurrency levels.
//
// Each worker repeats one iteration until the level's deadline: enqueue
// a job with a unique idempotency key, lease a ready job, and ack it.
// A lease in an iteration may return another worker's job, so the
// harness accounts for every enqueued job ID and every acked job ID
// and fails unless each enqueued job was acked exactly once.
//
// Run it through bench/load.sh, which writes bench/results-load.json.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/HridaySainathuni/go-job-queue/internal/queue"
)

// payloadBytes is the fixed job payload size used at every level.
const payloadBytes = 64

type levelResult struct {
	Workers            int     `json:"workers"`
	DurationSeconds    float64 `json:"duration_seconds"`
	JobsCompleted      int     `json:"jobs_completed"`
	ThroughputJobsPerS float64 `json:"throughput_jobs_per_sec"`
	IterationP50Ms     float64 `json:"iteration_p50_ms"`
	IterationP99Ms     float64 `json:"iteration_p99_ms"`
	EnqueueP50Ms       float64 `json:"enqueue_p50_ms"`
	EnqueueP99Ms       float64 `json:"enqueue_p99_ms"`
	LeaseP50Ms         float64 `json:"lease_p50_ms"`
	LeaseP99Ms         float64 `json:"lease_p99_ms"`
	AckP50Ms           float64 `json:"ack_p50_ms"`
	AckP99Ms           float64 `json:"ack_p99_ms"`
	Duplicates         int     `json:"duplicate_acks"`
	Missing            int     `json:"enqueued_never_acked"`
}

type report struct {
	Date            string        `json:"date"`
	GoVersion       string        `json:"go_version"`
	GOOS            string        `json:"goos"`
	GOARCH          string        `json:"goarch"`
	NumCPU          int           `json:"num_cpu"`
	QueueMode       string        `json:"queue_mode"`
	PayloadBytes    int           `json:"payload_bytes"`
	SecondsPerLevel float64       `json:"seconds_per_level"`
	Results         []levelResult `json:"results"`
}

// workerStats collects one worker's accounting and latencies. Workers
// keep private slices so measurement adds no shared lock of its own.
type workerStats struct {
	enqueued  []string
	acked     []string
	iteration []time.Duration
	enqueue   []time.Duration
	lease     []time.Duration
	ack       []time.Duration
	err       error
}

func main() {
	var (
		workersFlag = flag.String("workers", "1,8,32", "comma-separated worker concurrency levels")
		seconds     = flag.Float64("seconds", 3, "sustained seconds per level")
		out         = flag.String("out", "", "write JSON results to this path (default: stdout only)")
	)
	flag.Parse()

	levels, err := parseLevels(*workersFlag)
	if err != nil {
		fatal(err)
	}
	if *seconds <= 0 {
		fatal(fmt.Errorf("seconds must be positive, got %v", *seconds))
	}

	rep := report{
		Date:            time.Now().Format(time.RFC3339),
		GoVersion:       runtime.Version(),
		GOOS:            runtime.GOOS,
		GOARCH:          runtime.GOARCH,
		NumCPU:          runtime.NumCPU(),
		QueueMode:       "persistent BoltDB queue in a fresh temp directory per level",
		PayloadBytes:    payloadBytes,
		SecondsPerLevel: *seconds,
	}
	for _, workers := range levels {
		dir, err := os.MkdirTemp("", "go-job-queue-load-")
		if err != nil {
			fatal(err)
		}
		res, err := runLevel(workers, time.Duration(*seconds*float64(time.Second)), dir)
		os.RemoveAll(dir)
		if err != nil {
			fatal(fmt.Errorf("workers=%d: %w", workers, err))
		}
		rep.Results = append(rep.Results, res)
		fmt.Printf("workers=%d jobs=%d throughput=%.1f jobs/s iteration p50=%.3fms p99=%.3fms\n",
			res.Workers, res.JobsCompleted, res.ThroughputJobsPerS, res.IterationP50Ms, res.IterationP99Ms)
	}

	data, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		fatal(err)
	}
	data = append(data, '\n')
	if *out != "" {
		if err := os.MkdirAll(filepath.Dir(*out), 0o755); err != nil {
			fatal(err)
		}
		if err := os.WriteFile(*out, data, 0o644); err != nil {
			fatal(err)
		}
		fmt.Printf("wrote %s\n", *out)
	} else {
		fmt.Print(string(data))
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "load:", err)
	os.Exit(1)
}

func parseLevels(s string) ([]int, error) {
	var levels []int
	for _, part := range strings.Split(s, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil || n <= 0 {
			return nil, fmt.Errorf("invalid worker level %q", part)
		}
		levels = append(levels, n)
	}
	if len(levels) == 0 {
		return nil, fmt.Errorf("no worker levels given")
	}
	return levels, nil
}

// runLevel runs workers goroutines against a persistent queue in dir
// for duration, then verifies exactly-once accounting: every enqueued
// job ID acked once, no duplicates, none missing, queue empty.
func runLevel(workers int, duration time.Duration, dir string) (levelResult, error) {
	q, err := queue.Open(dir, queue.DefaultLeaseTimeout)
	if err != nil {
		return levelResult{}, err
	}
	defer q.Close()

	payload := make([]byte, payloadBytes)
	for i := range payload {
		payload[i] = 'x'
	}

	stats := make([]workerStats, workers)
	var wg sync.WaitGroup
	start := time.Now()
	deadline := start.Add(duration)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			st := &stats[w]
			for seq := 0; time.Now().Before(deadline); seq++ {
				iterStart := time.Now()

				key := fmt.Sprintf("load-w%d-%d", w, seq)
				job := q.Enqueue(payload, key)
				enqueueDone := time.Now()

				leased, leaseID, ok := q.Lease()
				leaseDone := time.Now()
				if !ok {
					st.err = fmt.Errorf("lease returned no job after enqueue %s", key)
					return
				}
				if err := q.Ack(leaseID); err != nil {
					st.err = fmt.Errorf("ack %s: %w", leased.ID, err)
					return
				}
				ackDone := time.Now()

				st.enqueued = append(st.enqueued, job.ID)
				st.acked = append(st.acked, leased.ID)
				st.enqueue = append(st.enqueue, enqueueDone.Sub(iterStart))
				st.lease = append(st.lease, leaseDone.Sub(enqueueDone))
				st.ack = append(st.ack, ackDone.Sub(leaseDone))
				st.iteration = append(st.iteration, ackDone.Sub(iterStart))
			}
		}(w)
	}
	wg.Wait()
	elapsed := time.Since(start)

	var all workerStats
	for w := range stats {
		if stats[w].err != nil {
			return levelResult{}, stats[w].err
		}
		all.enqueued = append(all.enqueued, stats[w].enqueued...)
		all.acked = append(all.acked, stats[w].acked...)
		all.iteration = append(all.iteration, stats[w].iteration...)
		all.enqueue = append(all.enqueue, stats[w].enqueue...)
		all.lease = append(all.lease, stats[w].lease...)
		all.ack = append(all.ack, stats[w].ack...)
	}
	if len(all.enqueued) == 0 {
		return levelResult{}, fmt.Errorf("no jobs completed in %v", duration)
	}

	duplicates, missing := verifyExactlyOnce(all.enqueued, all.acked)
	if duplicates > 0 || missing > 0 {
		return levelResult{}, fmt.Errorf("exactly-once check failed: %d duplicate acks, %d enqueued never acked", duplicates, missing)
	}
	if q.Len() != 0 {
		return levelResult{}, fmt.Errorf("queue not empty after run: %d jobs left", q.Len())
	}

	return levelResult{
		Workers:            workers,
		DurationSeconds:    elapsed.Seconds(),
		JobsCompleted:      len(all.acked),
		ThroughputJobsPerS: float64(len(all.acked)) / elapsed.Seconds(),
		IterationP50Ms:     ms(percentile(all.iteration, 50)),
		IterationP99Ms:     ms(percentile(all.iteration, 99)),
		EnqueueP50Ms:       ms(percentile(all.enqueue, 50)),
		EnqueueP99Ms:       ms(percentile(all.enqueue, 99)),
		LeaseP50Ms:         ms(percentile(all.lease, 50)),
		LeaseP99Ms:         ms(percentile(all.lease, 99)),
		AckP50Ms:           ms(percentile(all.ack, 50)),
		AckP99Ms:           ms(percentile(all.ack, 99)),
		Duplicates:         duplicates,
		Missing:            missing,
	}, nil
}

// verifyExactlyOnce counts acked IDs seen more than once (or never
// enqueued) and enqueued IDs never acked.
func verifyExactlyOnce(enqueued, acked []string) (duplicates, missing int) {
	enqueuedSet := make(map[string]bool, len(enqueued))
	for _, id := range enqueued {
		enqueuedSet[id] = true
	}
	ackedSet := make(map[string]bool, len(acked))
	for _, id := range acked {
		if ackedSet[id] || !enqueuedSet[id] {
			duplicates++
		}
		ackedSet[id] = true
	}
	for _, id := range enqueued {
		if !ackedSet[id] {
			missing++
		}
	}
	return duplicates, missing
}

// percentile returns the nearest-rank p-th percentile of samples.
func percentile(samples []time.Duration, p int) time.Duration {
	if len(samples) == 0 {
		return 0
	}
	sorted := append([]time.Duration(nil), samples...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	rank := (p*len(sorted) + 99) / 100 // ceil(p/100 * n)
	if rank < 1 {
		rank = 1
	}
	if rank > len(sorted) {
		rank = len(sorted)
	}
	return sorted[rank-1]
}

func ms(d time.Duration) float64 {
	return float64(d) / float64(time.Millisecond)
}
