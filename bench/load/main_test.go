package main

import (
	"testing"
	"time"
)

func TestPercentile(t *testing.T) {
	samples := []time.Duration{
		10 * time.Millisecond,
		1 * time.Millisecond,
		5 * time.Millisecond,
		3 * time.Millisecond,
	}
	if got := percentile(samples, 50); got != 3*time.Millisecond {
		t.Errorf("p50 = %v, want 3ms", got)
	}
	if got := percentile(samples, 99); got != 10*time.Millisecond {
		t.Errorf("p99 = %v, want 10ms", got)
	}
	if got := percentile(nil, 50); got != 0 {
		t.Errorf("p50 of no samples = %v, want 0", got)
	}
	// Input order must be left alone.
	if samples[0] != 10*time.Millisecond {
		t.Errorf("percentile reordered its input: %v", samples)
	}
}

func TestVerifyExactlyOnce(t *testing.T) {
	dup, missing := verifyExactlyOnce([]string{"a", "b"}, []string{"b", "a"})
	if dup != 0 || missing != 0 {
		t.Errorf("clean run: duplicates=%d missing=%d, want 0, 0", dup, missing)
	}
	dup, missing = verifyExactlyOnce([]string{"a", "b"}, []string{"a", "a"})
	if dup != 1 || missing != 1 {
		t.Errorf("duplicate run: duplicates=%d missing=%d, want 1, 1", dup, missing)
	}
}

func TestRunLevelExactlyOnce(t *testing.T) {
	res, err := runLevel(4, 200*time.Millisecond, t.TempDir())
	if err != nil {
		t.Fatalf("runLevel: %v", err)
	}
	if res.JobsCompleted == 0 {
		t.Fatal("runLevel completed no jobs")
	}
	if res.Duplicates != 0 || res.Missing != 0 {
		t.Errorf("duplicates=%d missing=%d, want 0, 0", res.Duplicates, res.Missing)
	}
	if res.ThroughputJobsPerS <= 0 || res.IterationP99Ms < res.IterationP50Ms {
		t.Errorf("implausible result: %+v", res)
	}
}
