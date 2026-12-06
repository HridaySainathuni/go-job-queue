package queue

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/HridaySainathuni/go-job-queue/internal/metrics"
)

func depth(t *testing.T, m *metrics.Metrics, state string) float64 {
	t.Helper()
	return testutil.ToFloat64(m.Depth.WithLabelValues(state))
}

func TestMetricsCountersIncrement(t *testing.T) {
	q := New(0)
	defer q.Stop()
	m := q.Metrics()

	if got := testutil.ToFloat64(m.Enqueued); got != 0 {
		t.Fatalf("enqueued counter = %v before any enqueue, want 0", got)
	}

	q.Enqueue([]byte("first"), "key-metrics-1")
	q.Enqueue([]byte("second"), "key-metrics-2")
	if got := testutil.ToFloat64(m.Enqueued); got != 2 {
		t.Fatalf("enqueued counter = %v, want 2", got)
	}
	if got := depth(t, m, metrics.StateReady); got != 2 {
		t.Fatalf("ready depth = %v, want 2", got)
	}

	_, leaseID, ok := q.Lease()
	if !ok {
		t.Fatal("expected a job to be available for lease")
	}
	if got := testutil.ToFloat64(m.Leased); got != 1 {
		t.Fatalf("leased counter = %v, want 1", got)
	}
	if got := depth(t, m, metrics.StateReady); got != 1 {
		t.Fatalf("ready depth = %v after lease, want 1", got)
	}
	if got := depth(t, m, metrics.StateLeased); got != 1 {
		t.Fatalf("leased depth = %v after lease, want 1", got)
	}

	if err := q.Ack(leaseID); err != nil {
		t.Fatalf("ack failed: %v", err)
	}
	if got := testutil.ToFloat64(m.Acked); got != 1 {
		t.Fatalf("acked counter = %v, want 1", got)
	}
	if got := depth(t, m, metrics.StateLeased); got != 0 {
		t.Fatalf("leased depth = %v after ack, want 0", got)
	}

	_, leaseID, ok = q.Lease()
	if !ok {
		t.Fatal("expected the second job to be available for lease")
	}
	if err := q.Nack(leaseID); err != nil {
		t.Fatalf("nack failed: %v", err)
	}
	if got := testutil.ToFloat64(m.Nacked); got != 1 {
		t.Fatalf("nacked counter = %v, want 1", got)
	}
	if got := depth(t, m, metrics.StateLeased); got != 0 {
		t.Fatalf("leased depth = %v after nack, want 0", got)
	}
}

func TestMetricsDuplicateEnqueueNotCounted(t *testing.T) {
	q := New(0)
	defer q.Stop()
	m := q.Metrics()

	q.Enqueue([]byte("payload"), "dup-metrics-key")
	q.Enqueue([]byte("different payload"), "dup-metrics-key")
	if got := testutil.ToFloat64(m.Enqueued); got != 1 {
		t.Fatalf("enqueued counter = %v after duplicate enqueue, want 1", got)
	}
}

func TestMetricsDeadLetter(t *testing.T) {
	q := NewWithConfig(Config{
		LeaseTimeout: time.Minute,
		MaxAttempts:  1,
		RetryBackoff: time.Millisecond,
	})
	defer q.Stop()
	m := q.Metrics()

	q.Enqueue([]byte("doomed"), "key-metrics-dead")
	_, leaseID, ok := q.Lease()
	if !ok {
		t.Fatal("expected a job to be available for lease")
	}
	if err := q.Nack(leaseID); err != nil {
		t.Fatalf("nack failed: %v", err)
	}
	if got := testutil.ToFloat64(m.DeadLettered); got != 1 {
		t.Fatalf("dead-lettered counter = %v, want 1", got)
	}
	if got := depth(t, m, metrics.StateDead); got != 1 {
		t.Fatalf("dead depth = %v, want 1", got)
	}
	if len(q.ListDeadLetter()) != 1 {
		t.Fatalf("dead-letter queue length = %d, want 1", len(q.ListDeadLetter()))
	}
}

func TestMetricsLeaseExpiration(t *testing.T) {
	q := New(50 * time.Millisecond)
	defer q.Stop()
	m := q.Metrics()

	q.Enqueue([]byte("slow task"), "key-metrics-expire")
	if _, _, ok := q.Lease(); !ok {
		t.Fatal("expected a job to be available for lease")
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		if got := testutil.ToFloat64(m.LeaseExpirations); got == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("lease expirations counter = %v after 2s, want 1",
				testutil.ToFloat64(m.LeaseExpirations))
		}
		time.Sleep(10 * time.Millisecond)
	}
}
