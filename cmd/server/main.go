// Command server is the entry point for a go-job-queue node.
//
// Without cluster flags it runs the original single node: a persisted
// queue plus a /metrics HTTP endpoint. With -node-id, -raft-addr, and
// -peers it also starts a Raft node (internal/cluster) so the process
// can run as one member of a 3-node cluster, which is how
// docker-compose.yml runs it.
//
// The HTTP surface is deliberately minimal: /metrics (Prometheus),
// /healthz (node and leader state as JSON), and POST /enqueue. There
// is no gRPC API, and no lease/ack/nack endpoint: leases, acks, and
// nacks are still local to each node and are not exposed over the
// network. Only enqueue replicates, and only the leader accepts it.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/hashicorp/raft"

	"github.com/HridaySainathuni/go-job-queue/internal/cluster"
	"github.com/HridaySainathuni/go-job-queue/internal/queue"
)

func main() {
	dataDir := flag.String("data", "data", "directory holding the queue database")
	metricsAddr := flag.String("metrics-addr", ":9090", "address for the HTTP endpoint (/metrics, /healthz, /enqueue)")
	nodeID := flag.String("node-id", "", "Raft server ID; empty runs a single node without replication")
	raftAddr := flag.String("raft-addr", "", "Raft listen/advertise address, for example node1:7000 (cluster mode)")
	raftData := flag.String("raft-data", "", "directory holding Raft state; defaults to <data>/raft (cluster mode)")
	peersFlag := flag.String("peers", "", "comma-separated id=addr list of every cluster member, including this node (cluster mode)")
	flag.Parse()

	peers, err := parseClusterFlags(*nodeID, *raftAddr, *peersFlag)
	if err != nil {
		log.Fatalf("cluster flags: %v", err)
	}

	q, err := queue.Open(*dataDir, queue.DefaultLeaseTimeout)
	if err != nil {
		log.Fatalf("open queue: %v", err)
	}

	var node *cluster.Node
	if *nodeID != "" {
		dir := *raftData
		if dir == "" {
			dir = filepath.Join(*dataDir, "raft")
		}
		node, err = cluster.New(cluster.Config{
			ID:        raft.ServerID(*nodeID),
			Address:   raft.ServerAddress(*raftAddr),
			DataDir:   dir,
			Bootstrap: peers,
		}, q)
		if err != nil {
			log.Fatalf("start cluster node: %v", err)
		}
	}

	mux := http.NewServeMux()
	mux.Handle("/metrics", q.Metrics().Handler())
	mux.HandleFunc("/healthz", healthHandler(*nodeID, node, q))
	mux.HandleFunc("/enqueue", enqueueHandler(node, q))
	httpServer := &http.Server{Addr: *metricsAddr, Handler: mux}
	go func() {
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("http server: %v", err)
		}
	}()

	if node != nil {
		log.Printf("go-job-queue node %s ready (cluster of %d, raft on %s, persisted in %s, metrics on %s/metrics)",
			*nodeID, len(peers), *raftAddr, *dataDir, *metricsAddr)
	} else {
		log.Printf("go-job-queue node ready (single-node, persisted in %s, lease timeout %s, metrics on %s/metrics)",
			*dataDir, queue.DefaultLeaseTimeout, *metricsAddr)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Println("shutting down")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := httpServer.Shutdown(ctx); err != nil {
		log.Printf("http server shutdown: %v", err)
	}
	if node != nil {
		if err := node.Shutdown(); err != nil {
			log.Printf("cluster node shutdown: %v", err)
		}
	}
	if err := q.Close(); err != nil {
		log.Printf("close queue: %v", err)
	}
}

// parseClusterFlags validates the cluster flags and returns the Raft
// bootstrap server list. All three flags must be set together, or none
// of them (single-node mode, which returns nil, nil). The peer list
// must include this node with the same address as -raft-addr, because
// Raft identifies members by that address.
func parseClusterFlags(nodeID, raftAddr, peersFlag string) ([]raft.Server, error) {
	if nodeID == "" && raftAddr == "" && peersFlag == "" {
		return nil, nil
	}
	if nodeID == "" || raftAddr == "" || peersFlag == "" {
		return nil, errors.New("-node-id, -raft-addr, and -peers must be set together")
	}
	peers, err := parsePeers(peersFlag)
	if err != nil {
		return nil, err
	}
	for _, p := range peers {
		if string(p.ID) == nodeID {
			if string(p.Address) != raftAddr {
				return nil, fmt.Errorf("peer %s has address %s, but -raft-addr is %s", nodeID, p.Address, raftAddr)
			}
			return peers, nil
		}
	}
	return nil, fmt.Errorf("peer list does not include this node (%s)", nodeID)
}

// parsePeers parses "id=addr,id=addr" into Raft servers, rejecting
// empty entries and duplicate IDs or addresses.
func parsePeers(s string) ([]raft.Server, error) {
	var peers []raft.Server
	ids := map[string]bool{}
	addrs := map[string]bool{}
	for _, entry := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(entry), "=")
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("peer %q is not in id=addr form", entry)
		}
		if ids[id] {
			return nil, fmt.Errorf("duplicate peer ID %q", id)
		}
		if addrs[addr] {
			return nil, fmt.Errorf("duplicate peer address %q", addr)
		}
		ids[id] = true
		addrs[addr] = true
		peers = append(peers, raft.Server{ID: raft.ServerID(id), Address: raft.ServerAddress(addr)})
	}
	if len(peers) == 0 {
		return nil, errors.New("peer list is empty")
	}
	return peers, nil
}

// healthHandler reports node and leader state so Compose users and
// scripts can find the leader without reading logs. In single-node
// mode node is nil and the node reports itself as leader.
func healthHandler(nodeID string, node *cluster.Node, q *queue.Queue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body := map[string]any{
			"node_id":     nodeID,
			"leader":      nodeID,
			"is_leader":   true,
			"queue_depth": q.Len(),
		}
		if node != nil {
			body["leader"] = string(node.Leader())
			body["is_leader"] = node.IsLeader()
		}
		writeJSON(w, http.StatusOK, body)
	}
}

type enqueueRequest struct {
	Payload        string `json:"payload"`
	IdempotencyKey string `json:"idempotency_key"`
}

// enqueueHandler accepts POST /enqueue with a JSON body of
// {"payload": "...", "idempotency_key": "..."}. In cluster mode the
// enqueue goes through Raft and only the leader accepts it; a follower
// answers 409 with the current leader ID so the caller can retry
// there. There is no forwarding.
func enqueueHandler(node *cluster.Node, q *queue.Queue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			writeJSON(w, http.StatusMethodNotAllowed, map[string]any{"error": "use POST"})
			return
		}
		var req enqueueRequest
		dec := json.NewDecoder(io.LimitReader(r.Body, 1<<20))
		if err := dec.Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": "invalid JSON body: " + err.Error()})
			return
		}
		if node == nil {
			job := q.Enqueue([]byte(req.Payload), req.IdempotencyKey)
			writeJSON(w, http.StatusOK, map[string]any{"job_id": job.ID})
			return
		}
		job, err := node.Enqueue([]byte(req.Payload), req.IdempotencyKey)
		if errors.Is(err, cluster.ErrNotLeader) {
			writeJSON(w, http.StatusConflict, map[string]any{
				"error":  "not the leader",
				"leader": string(node.Leader()),
			})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"job_id": job.ID})
	}
}

func writeJSON(w http.ResponseWriter, status int, body map[string]any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}
