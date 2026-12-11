// Package queue implements a single-node job queue with disk persistence.
//
// Jobs are stored in a BoltDB file and reloaded on startup, so a
// restarted server resumes with its queue intact. Delivery is
// at-least-once: a leased job that is not acknowledged before its lease
// expires, or that the worker nacks, becomes available for leasing
// again after a backoff delay, with its attempt count incremented.
// After MaxAttempts failed attempts the job moves to a dead-letter
// queue instead of being re-queued.
package queue

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sort"
	"sync"
	"time"

	"go.etcd.io/bbolt"

	"github.com/HridaySainathuni/go-job-queue/internal/metrics"
)

// Job is a unit of work held by the queue.
type Job struct {
	// ID uniquely identifies the job within this queue.
	ID string
	// IdempotencyKey is the caller-supplied key used to deduplicate
	// enqueues. Empty means no deduplication for this job.
	IdempotencyKey string
	// Payload is the opaque job body supplied at enqueue time.
	Payload []byte
	// Attempts counts how many times the job has been leased.
	Attempts int
}

// ErrNotFound is returned when an ack or nack names an unknown lease.
var ErrNotFound = errors.New("queue: lease not found")

// DefaultLeaseTimeout is the lease duration used when the caller
// passes a non-positive timeout.
const DefaultLeaseTimeout = 30 * time.Second

// DefaultMaxAttempts is the number of failed attempts after which a
// job moves to the dead-letter queue instead of being re-queued.
const DefaultMaxAttempts = 3

// DefaultRetryBackoff is the base delay before a failed job can be
// leased again. The delay doubles after each failed attempt, up to
// maxBackoff.
const DefaultRetryBackoff = time.Second

// maxBackoff caps the exponential retry delay.
const maxBackoff = time.Minute

// Config configures a Queue. A zero value in any field selects the
// default for that field.
type Config struct {
	// LeaseTimeout is how long a lease lasts before the job becomes
	// available again.
	LeaseTimeout time.Duration
	// MaxAttempts is the number of failed attempts after which a job
	// moves to the dead-letter queue instead of being re-queued.
	MaxAttempts int
	// RetryBackoff is the base delay before a failed job can be
	// leased again; it doubles after each failed attempt.
	RetryBackoff time.Duration
	// Metrics is the Prometheus metrics set the queue reports to. A
	// nil value selects a fresh private set.
	Metrics *metrics.Metrics
}

type jobState struct {
	job       Job
	leased    bool
	leaseID   string
	deadline  time.Time
	completed bool
	readySeq  uint64 // FIFO position while ready; 0 when leased
	// notBefore is the earliest time the job may be leased again,
	// set while it waits out its retry backoff. Zero when the job
	// is ready or leased.
	notBefore time.Time
	// dead marks a job that exhausted its attempts and was moved to
	// the dead-letter queue. Dead jobs are no longer in byID.
	dead bool
}

// Queue is a thread-safe, single-node job queue. When opened with Open,
// jobs are persisted to disk on every mutation and reloaded on startup;
// a queue built with New keeps jobs in memory only.
type Queue struct {
	mu           sync.Mutex
	leaseTimeout time.Duration
	maxAttempts  int
	retryBackoff time.Duration
	sweepEvery   time.Duration
	db           *bbolt.DB // nil for in-memory queues

	byID         map[string]*jobState
	byKey        map[string]string // idempotency key -> job ID
	ready        []string          // job IDs waiting to be leased, FIFO order
	leased       map[string]string // lease ID -> job ID
	dead         []string          // dead-lettered job IDs, in order
	deadJobs     map[string]Job    // dead-lettered job ID -> job
	nextReadySeq uint64
	m            *metrics.Metrics

	stopCh chan struct{}
	doneCh chan struct{}
}

// New returns an empty in-memory Queue with default retry settings. A
// non-positive leaseTimeout selects DefaultLeaseTimeout. The queue runs
// a background sweeper that returns expired leases to the ready list;
// call Stop to shut it down.
func New(leaseTimeout time.Duration) *Queue {
	return NewWithConfig(Config{LeaseTimeout: leaseTimeout})
}

// NewWithConfig returns an empty in-memory Queue configured by cfg. A
// zero value in any field selects the default for that field.
func NewWithConfig(cfg Config) *Queue {
	return newQueue(cfg, nil)
}

// newQueue builds a Queue, optionally backed by db. The caller must hold
// no lock; Open loads stored jobs after this returns.
func newQueue(cfg Config, db *bbolt.DB) *Queue {
	if cfg.LeaseTimeout <= 0 {
		cfg.LeaseTimeout = DefaultLeaseTimeout
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = DefaultMaxAttempts
	}
	if cfg.RetryBackoff <= 0 {
		cfg.RetryBackoff = DefaultRetryBackoff
	}
	if cfg.Metrics == nil {
		cfg.Metrics = metrics.New()
	}
	q := &Queue{
		leaseTimeout: cfg.LeaseTimeout,
		maxAttempts:  cfg.MaxAttempts,
		retryBackoff: cfg.RetryBackoff,
		sweepEvery:   cfg.LeaseTimeout / 2,
		db:           db,
		byID:         make(map[string]*jobState),
		byKey:        make(map[string]string),
		leased:       make(map[string]string),
		deadJobs:     make(map[string]Job),
		m:            cfg.Metrics,
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	if q.sweepEvery < 10*time.Millisecond {
		q.sweepEvery = 10 * time.Millisecond
	}
	go q.sweepLoop()
	return q
}

// Stop shuts down the background lease sweeper.
func (q *Queue) Stop() {
	close(q.stopCh)
	<-q.doneCh
}

// Metrics returns the Prometheus metrics set this queue reports to.
func (q *Queue) Metrics() *metrics.Metrics {
	return q.m
}

// updateDepthLocked refreshes the queue depth gauge from the live job
// counts. The caller must hold q.mu.
func (q *Queue) updateDepthLocked() {
	q.m.SetDepth(len(q.ready), len(q.leased), len(q.dead))
}

// Enqueue adds a job carrying payload to the queue and returns it. When
// idempotencyKey is non-empty and a job with that key already exists, the
// existing job is returned and no duplicate is created.
func (q *Queue) Enqueue(payload []byte, idempotencyKey string) Job {
	q.mu.Lock()
	defer q.mu.Unlock()

	if idempotencyKey != "" {
		if id, ok := q.byKey[idempotencyKey]; ok {
			return q.byID[id].job
		}
	}

	id := newID()
	job := Job{
		ID:             id,
		IdempotencyKey: idempotencyKey,
		Payload:        payload,
	}
	st := &jobState{job: job, readySeq: q.nextReadySeq}
	q.nextReadySeq++
	q.byID[id] = st
	if idempotencyKey != "" {
		q.byKey[idempotencyKey] = id
	}
	q.ready = append(q.ready, id)
	q.persistLocked(st)
	q.m.Enqueued.Inc()
	q.updateDepthLocked()
	return job
}

// EnqueueApplied inserts a job whose ID was already assigned, as applied
// from the replicated log. Every replica applies the same command, so
// every replica stores the same job ID. Like Enqueue it is idempotent:
// a job with the same idempotency key or the same ID is returned
// unchanged instead of being stored twice.
func (q *Queue) EnqueueApplied(job Job) Job {
	q.mu.Lock()
	defer q.mu.Unlock()

	if job.IdempotencyKey != "" {
		if id, ok := q.byKey[job.IdempotencyKey]; ok {
			return q.byID[id].job
		}
	}
	if st, ok := q.byID[job.ID]; ok {
		return st.job
	}

	st := &jobState{job: job, readySeq: q.nextReadySeq}
	q.nextReadySeq++
	q.byID[job.ID] = st
	if job.IdempotencyKey != "" {
		q.byKey[job.IdempotencyKey] = job.ID
	}
	q.ready = append(q.ready, job.ID)
	q.persistLocked(st)
	q.m.Enqueued.Inc()
	q.updateDepthLocked()
	return job
}

// Lease returns the oldest ready job and a lease ID for it. The job is
// reserved until the lease expires or the caller acks or nacks it. When
// no job is ready, ok is false.
func (q *Queue) Lease() (job Job, leaseID string, ok bool) {
	q.mu.Lock()
	defer q.mu.Unlock()

	now := time.Now()
	q.reclaimExpiredLocked(now)
	q.promoteWaitingLocked(now)
	if len(q.ready) == 0 {
		return Job{}, "", false
	}

	id := q.ready[0]
	q.ready = q.ready[1:]
	st := q.byID[id]
	st.leased = true
	st.leaseID = newID()
	st.deadline = time.Now().Add(q.leaseTimeout)
	st.readySeq = 0
	st.notBefore = time.Time{}
	st.job.Attempts++
	q.leased[st.leaseID] = id
	q.persistLocked(st)
	q.m.Leased.Inc()
	q.updateDepthLocked()
	return st.job, st.leaseID, true
}

// Ack removes the job held under leaseID from the queue. It returns
// ErrNotFound when no live lease matches.
func (q *Queue) Ack(leaseID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	id, ok := q.leased[leaseID]
	if !ok {
		return ErrNotFound
	}
	delete(q.leased, leaseID)
	st := q.byID[id]
	st.completed = true
	st.leased = false
	delete(q.byID, id)
	if st.job.IdempotencyKey != "" {
		delete(q.byKey, st.job.IdempotencyKey)
	}
	q.deleteLocked(id)
	q.m.Acked.Inc()
	q.updateDepthLocked()
	return nil
}

// Nack records a failed attempt for the job held under leaseID. The
// job waits out its retry backoff before it can be leased again, or
// moves to the dead-letter queue when it has used up its attempts. It
// returns ErrNotFound when no live lease matches.
func (q *Queue) Nack(leaseID string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	id, ok := q.leased[leaseID]
	if !ok {
		return ErrNotFound
	}
	q.failLocked(q.byID[id], time.Now())
	q.m.Nacked.Inc()
	q.updateDepthLocked()
	return nil
}

// ListDeadLetter returns the jobs that exhausted their attempts, in
// the order they were dead-lettered.
func (q *Queue) ListDeadLetter() []Job {
	q.mu.Lock()
	defer q.mu.Unlock()

	out := make([]Job, 0, len(q.dead))
	for _, id := range q.dead {
		out = append(out, q.deadJobs[id])
	}
	return out
}

// Get returns the job with the given ID, reporting whether it exists.
// Leased jobs are returned too; completed jobs are gone.
func (q *Queue) Get(id string) (Job, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	st, ok := q.byID[id]
	if !ok {
		return Job{}, false
	}
	return st.job, true
}

// Len returns the number of jobs currently in the queue, ready or leased.
func (q *Queue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.byID)
}

// reclaimExpiredLocked returns leased jobs whose deadline has passed
// to the retry path: each counts as a failed attempt. The caller must
// hold q.mu.
func (q *Queue) reclaimExpiredLocked(now time.Time) {
	for _, id := range q.leased {
		st := q.byID[id]
		if now.After(st.deadline) {
			q.m.LeaseExpirations.Inc()
			q.failLocked(st, now)
		}
	}
}

// failLocked handles one failed attempt for a leased job: its lease
// expired or the worker nacked it. When the job has used up its
// attempts it moves to the dead-letter queue; otherwise it waits out a
// backoff delay before it can be leased again. The caller must hold
// q.mu, and the job must be leased.
func (q *Queue) failLocked(st *jobState, now time.Time) {
	delete(q.leased, st.leaseID)
	st.leased = false
	st.leaseID = ""
	st.deadline = time.Time{}
	if st.job.Attempts >= q.maxAttempts {
		q.deadLetterLocked(st)
		return
	}
	st.notBefore = now.Add(q.backoffFor(st.job.Attempts))
	st.readySeq = q.nextReadySeq
	q.nextReadySeq++
	q.persistLocked(st)
}

// deadLetterLocked moves st out of the live queue and into the
// dead-letter queue. The caller must hold q.mu.
func (q *Queue) deadLetterLocked(st *jobState) {
	delete(q.byID, st.job.ID)
	if st.job.IdempotencyKey != "" {
		delete(q.byKey, st.job.IdempotencyKey)
	}
	st.dead = true
	q.dead = append(q.dead, st.job.ID)
	q.deadJobs[st.job.ID] = st.job
	q.persistLocked(st)
	q.m.DeadLettered.Inc()
}

// promoteWaitingLocked moves jobs whose backoff has elapsed to the
// ready list, in the order they failed. The caller must hold q.mu.
func (q *Queue) promoteWaitingLocked(now time.Time) {
	var waiting []*jobState
	for _, st := range q.byID {
		if !st.leased && !st.notBefore.IsZero() && !now.Before(st.notBefore) {
			waiting = append(waiting, st)
		}
	}
	sort.Slice(waiting, func(i, j int) bool { return waiting[i].readySeq < waiting[j].readySeq })
	for _, st := range waiting {
		st.notBefore = time.Time{}
		st.readySeq = q.nextReadySeq
		q.nextReadySeq++
		q.ready = append(q.ready, st.job.ID)
		q.persistLocked(st)
	}
}

// backoffFor returns the retry delay after the given number of failed
// attempts: the base backoff doubled after each attempt, capped at
// maxBackoff.
func (q *Queue) backoffFor(attempts int) time.Duration {
	d := q.retryBackoff
	for i := 1; i < attempts; i++ {
		d *= 2
		if d >= maxBackoff {
			return maxBackoff
		}
	}
	return d
}

func (q *Queue) sweepLoop() {
	defer close(q.doneCh)
	t := time.NewTicker(q.sweepEvery)
	defer t.Stop()
	for {
		select {
		case <-q.stopCh:
			return
		case now := <-t.C:
			q.mu.Lock()
			q.reclaimExpiredLocked(now)
			q.promoteWaitingLocked(now)
			q.updateDepthLocked()
			q.mu.Unlock()
		}
	}
}

func newID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b[:])
}
