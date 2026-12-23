package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/HridaySainathuni/go-job-queue/internal/queue"
)

const testPeers = "node1=node1:7000,node2=node2:7000,node3=node3:7000"

func TestParseClusterFlagsSingleNode(t *testing.T) {
	peers, err := parseClusterFlags("", "", "")
	if err != nil {
		t.Fatalf("parseClusterFlags: %v", err)
	}
	if peers != nil {
		t.Fatalf("peers = %v, want nil for single-node mode", peers)
	}
}

func TestParseClusterFlagsValid(t *testing.T) {
	peers, err := parseClusterFlags("node2", "node2:7000", testPeers)
	if err != nil {
		t.Fatalf("parseClusterFlags: %v", err)
	}
	if len(peers) != 3 {
		t.Fatalf("got %d peers, want 3", len(peers))
	}
	if peers[1].ID != "node2" || peers[1].Address != "node2:7000" {
		t.Fatalf("peers[1] = %+v, want node2 at node2:7000", peers[1])
	}
}

func TestParseClusterFlagsRejectsBadInput(t *testing.T) {
	cases := []struct {
		name               string
		nodeID, addr, list string
	}{
		{"partial flags", "node1", "", testPeers},
		{"self missing from peers", "node9", "node9:7000", testPeers},
		{"self address mismatch", "node1", "node1:9999", testPeers},
		{"peer not id=addr", "node1", "node1:7000", "node1:7000"},
		{"duplicate ID", "node1", "node1:7000", "node1=node1:7000,node1=node2:7000"},
		{"duplicate address", "node1", "node1:7000", "node1=node1:7000,node2=node1:7000"},
		{"empty entry", "node1", "node1:7000", "node1=node1:7000,"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseClusterFlags(tc.nodeID, tc.addr, tc.list); err == nil {
				t.Fatal("parseClusterFlags succeeded, want error")
			}
		})
	}
}

func TestHealthAndEnqueueSingleNode(t *testing.T) {
	q := queue.New(0)
	defer q.Stop()

	rec := httptest.NewRecorder()
	healthHandler("", nil, q)(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("healthz status = %d, want 200", rec.Code)
	}
	var health map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil {
		t.Fatalf("healthz body: %v", err)
	}
	if health["is_leader"] != true || health["queue_depth"] != float64(0) {
		t.Fatalf("healthz = %v, want is_leader true and depth 0", health)
	}

	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/enqueue",
		strings.NewReader(`{"payload":"hello","idempotency_key":"k1"}`))
	enqueueHandler(nil, q)(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("enqueue status = %d, want 200: %s", rec.Code, rec.Body)
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("enqueue body: %v", err)
	}
	if resp["job_id"] == "" || resp["job_id"] == nil {
		t.Fatalf("enqueue response = %v, want a job_id", resp)
	}
	if q.Len() != 1 {
		t.Fatalf("queue length = %d, want 1", q.Len())
	}
}

func TestEnqueueRejectsBadRequests(t *testing.T) {
	q := queue.New(0)
	defer q.Stop()
	handler := enqueueHandler(nil, q)

	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodGet, "/enqueue", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("GET status = %d, want 405", rec.Code)
	}

	rec = httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/enqueue", strings.NewReader("not json")))
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad JSON status = %d, want 400", rec.Code)
	}
	if q.Len() != 0 {
		t.Fatalf("queue length = %d after bad requests, want 0", q.Len())
	}
}
