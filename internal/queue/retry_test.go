package queue

import (
	"testing"
	"time"
)

// leaseUntil polls Lease until a job is available or the deadline
// passes, and reports whether one was leased.
func leaseUntil(t *testing.T, q *Queue, timeout time.Duration) (Job, string, bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		job, leaseID, ok := q.Lease()
		if ok {
			return job, leaseID, true
		}
		if time.Now().After(deadline) {
			return Job{}, "", false
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestLeaseTimeoutRequeuesJobAfterBackoff(t *testing.T) {
	q := NewWithConfig(Config{
		LeaseTimeout: 50 * time.Millisecond,
		MaxAttempts:  3,
		RetryBackoff: 200 * time.Millisecond,
	})
	defer q.Stop()

	enqueued := q.Enqueue([]byte("slow task"), "key-backoff")
	if _, _, ok := q.Lease(); !ok {
		t.Fatal("expected a job to be available for lease")
	}

	// The lease expires, but the job is still backing off, so it
	// must not be leasable yet.
	time.Sleep(100 * time.Millisecond)
	if _, _, ok := q.Lease(); ok {
		t.Fatal("leased a job still inside its retry backoff")
	}

	leased, _, ok := leaseUntil(t, q, 2*time.Second)
	if !ok {
		t.Fatal("job never became available after its lease timeout and backoff")
	}
	if leased.ID != enqueued.ID {
		t.Fatalf("re-leased job %q, want %q", leased.ID, enqueued.ID)
	}
	if leased.Attempts != 2 {
		t.Fatalf("re-leased job attempts = %d, want 2", leased.Attempts)
	}
}

func TestJobFailsNTimesLandsInDeadLetter(t *testing.T) {
	q := NewWithConfig(Config{
		LeaseTimeout: 50 * time.Millisecond,
		MaxAttempts:  3,
		RetryBackoff: 20 * time.Millisecond,
	})
	defer q.Stop()

	enqueued := q.Enqueue([]byte("always fails"), "key-dead")
	for attempt := 1; attempt <= 3; attempt++ {
		leased, leaseID, ok := leaseUntil(t, q, 2*time.Second)
		if !ok {
			t.Fatalf("job never became available for attempt %d", attempt)
		}
		if leased.ID != enqueued.ID {
			t.Fatalf("attempt %d leased job %q, want %q", attempt, leased.ID, enqueued.ID)
		}
		if leased.Attempts != attempt {
			t.Fatalf("attempt %d job attempts = %d, want %d", attempt, leased.Attempts, attempt)
		}
		if err := q.Nack(leaseID); err != nil {
			t.Fatalf("attempt %d nack failed: %v", attempt, err)
		}
	}

	// After three failures the job is dead-lettered, not re-queued.
	if got := q.Len(); got != 0 {
		t.Fatalf("queue length = %d after %d failures, want 0", got, 3)
	}
	dead := q.ListDeadLetter()
	if len(dead) != 1 {
		t.Fatalf("dead-letter queue holds %d jobs, want 1", len(dead))
	}
	if dead[0].ID != enqueued.ID {
		t.Fatalf("dead-lettered job %q, want %q", dead[0].ID, enqueued.ID)
	}
	if dead[0].Attempts != 3 {
		t.Fatalf("dead-lettered job attempts = %d, want 3", dead[0].Attempts)
	}
	if _, _, ok := leaseUntil(t, q, 300*time.Millisecond); ok {
		t.Fatal("dead-lettered job must not be leasable again")
	}
}

func TestLeaseTimeoutFailureCountsTowardDeadLetter(t *testing.T) {
	q := NewWithConfig(Config{
		LeaseTimeout: 50 * time.Millisecond,
		MaxAttempts:  2,
		RetryBackoff: 20 * time.Millisecond,
	})
	defer q.Stop()

	enqueued := q.Enqueue([]byte("never acked"), "key-expire")
	// Let the lease expire twice without acking.
	for attempt := 1; attempt <= 2; attempt++ {
		leased, _, ok := leaseUntil(t, q, 2*time.Second)
		if !ok {
			t.Fatalf("job never became available for attempt %d", attempt)
		}
		if leased.ID != enqueued.ID {
			t.Fatalf("attempt %d leased job %q, want %q", attempt, leased.ID, enqueued.ID)
		}
	}

	// The second lease expires and the job is dead-lettered.
	deadline := time.Now().Add(2 * time.Second)
	var dead []Job
	for {
		dead = q.ListDeadLetter()
		if len(dead) == 1 {
			break
		}
		if time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(dead) != 1 || dead[0].ID != enqueued.ID {
		t.Fatalf("dead-letter queue = %v, want job %s", dead, enqueued.ID)
	}
	if _, _, ok := leaseUntil(t, q, 300*time.Millisecond); ok {
		t.Fatal("dead-lettered job must not be leasable again")
	}
}

func TestAckBeforeTimeoutNeverRequeued(t *testing.T) {
	q := NewWithConfig(Config{
		LeaseTimeout: 50 * time.Millisecond,
		MaxAttempts:  3,
		RetryBackoff: 20 * time.Millisecond,
	})
	defer q.Stop()

	q.Enqueue([]byte("quick task"), "key-ack-fast")
	_, leaseID, ok := q.Lease()
	if !ok {
		t.Fatal("expected a job to be available for lease")
	}
	if err := q.Ack(leaseID); err != nil {
		t.Fatalf("ack failed: %v", err)
	}

	// Wait past the lease timeout and the retry backoff: the acked
	// job must not come back.
	time.Sleep(200 * time.Millisecond)
	if _, _, ok := q.Lease(); ok {
		t.Fatal("acked job was re-queued")
	}
	if got := q.Len(); got != 0 {
		t.Fatalf("queue length = %d after ack, want 0", got)
	}
	if dead := q.ListDeadLetter(); len(dead) != 0 {
		t.Fatalf("dead-letter queue holds %d jobs after ack, want 0", len(dead))
	}
}

func TestDeadLetterSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{
		LeaseTimeout: 50 * time.Millisecond,
		MaxAttempts:  2,
		RetryBackoff: 20 * time.Millisecond,
	}
	q, err := OpenWithConfig(dir, cfg)
	if err != nil {
		t.Fatalf("open queue: %v", err)
	}
	enqueued := q.Enqueue([]byte("always fails"), "key-dead-restart")
	for attempt := 1; attempt <= 2; attempt++ {
		leased, leaseID, ok := leaseUntil(t, q, 2*time.Second)
		if !ok {
			t.Fatalf("job never became available for attempt %d", attempt)
		}
		if leased.ID != enqueued.ID {
			t.Fatalf("attempt %d leased job %q, want %q", attempt, leased.ID, enqueued.ID)
		}
		if err := q.Nack(leaseID); err != nil {
			t.Fatalf("attempt %d nack failed: %v", attempt, err)
		}
	}
	if dead := q.ListDeadLetter(); len(dead) != 1 {
		t.Fatalf("dead-letter queue holds %d jobs before restart, want 1", len(dead))
	}

	if err := q.Close(); err != nil {
		t.Fatalf("close queue: %v", err)
	}
	q, err = OpenWithConfig(dir, cfg)
	if err != nil {
		t.Fatalf("reopen queue: %v", err)
	}
	defer func() {
		if err := q.Close(); err != nil {
			t.Fatalf("close queue: %v", err)
		}
	}()

	dead := q.ListDeadLetter()
	if len(dead) != 1 || dead[0].ID != enqueued.ID {
		t.Fatalf("dead-letter queue after restart = %v, want job %s", dead, enqueued.ID)
	}
	if _, _, ok := q.Lease(); ok {
		t.Fatal("dead-lettered job became leasable after restart")
	}
}
