// Command server is the entry point for the go-job-queue node.
//
// Milestone 2 wires the queue to disk persistence: jobs survive a
// restart of the server. Milestone 5 exposes the queue's Prometheus
// metrics on a /metrics HTTP endpoint. There is no network API or
// replication yet.
package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/HridaySainathuni/go-job-queue/internal/queue"
)

func main() {
	dataDir := flag.String("data", "data", "directory holding the queue database")
	metricsAddr := flag.String("metrics-addr", ":9090", "address for the Prometheus /metrics HTTP endpoint")
	flag.Parse()

	q, err := queue.Open(*dataDir, queue.DefaultLeaseTimeout)
	if err != nil {
		log.Fatalf("open queue: %v", err)
	}
	defer func() {
		if err := q.Close(); err != nil {
			log.Printf("close queue: %v", err)
		}
	}()

	mux := http.NewServeMux()
	mux.Handle("/metrics", q.Metrics().Handler())
	metricsServer := &http.Server{
		Addr:    *metricsAddr,
		Handler: mux,
	}
	go func() {
		if err := metricsServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Printf("metrics server: %v", err)
		}
	}()

	log.Printf("go-job-queue node ready (single-node, persisted in %s, lease timeout %s, metrics on %s/metrics)", *dataDir, queue.DefaultLeaseTimeout, *metricsAddr)

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Println("shutting down")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := metricsServer.Shutdown(ctx); err != nil {
		log.Printf("metrics server shutdown: %v", err)
	}
}
