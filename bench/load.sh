#!/bin/sh
# Reproduce the load results in bench/results-load.json.
# Measures sustained enqueue/lease/ack throughput and p50/p99 latency
# against a persistent BoltDB queue at 1, 8, and 32 workers, 3 seconds
# per level. Set GO to a specific Go binary if `go` is not on PATH.
set -eu
cd "$(dirname "$0")/.."
"${GO:-go}" run ./bench/load -workers 1,8,32 -seconds 3 -out bench/results-load.json
