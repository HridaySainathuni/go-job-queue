package metrics

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestMetricsEndpointReturnsCounterLines(t *testing.T) {
	m := New()
	m.Enqueued.Inc()
	m.Enqueued.Inc()
	m.Leased.Inc()
	m.Acked.Inc()

	srv := httptest.NewServer(m.Handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatalf("GET /metrics failed: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want %d", resp.StatusCode, http.StatusOK)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("reading /metrics body: %v", err)
	}

	for _, want := range []string{
		"jobqueue_jobs_enqueued_total 2",
		"jobqueue_jobs_leased_total 1",
		"jobqueue_jobs_acked_total 1",
		`jobqueue_queue_depth{state="ready"} 0`,
		`jobqueue_queue_depth{state="leased"} 0`,
		`jobqueue_queue_depth{state="dead"} 0`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("/metrics body missing %q:\n%s", want, body)
		}
	}
}
