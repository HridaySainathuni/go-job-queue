#!/bin/sh
# Reproduce the chaos results in bench/results-chaos.json.
# Runs the four Milestone 6 chaos tests (kill leader, kill follower,
# partition one node at the Raft transport layer, restart mid-lease)
# and assembles their CHAOS_RESULT lines into the results file.
# Set GO to a specific Go binary if `go` is not on PATH.
set -eu
cd "$(dirname "$0")/.."
GO="${GO:-go}"

log="$(mktemp)"
trap 'rm -f "$log"' EXIT
"$GO" test ./internal/cluster/ -run 'TestChaos' -count=1 -v >"$log" 2>&1 || {
	cat "$log"
	exit 1
}
grep -E '^(--- PASS|--- FAIL|ok)' "$log" || true

GO_VERSION="$("$GO" version | awk '{print $3}')" python3 - "$log" bench/results-chaos.json <<'PY'
import datetime
import json
import os
import sys

log_path, out_path = sys.argv[1], sys.argv[2]
results = []
with open(log_path) as f:
    for line in f:
        if "CHAOS_RESULT " in line:
            results.append(json.loads(line.split("CHAOS_RESULT ", 1)[1]))

expected = ["kill_leader", "kill_follower", "partition_one_node", "restart_mid_lease"]
got = [r["scenario"] for r in results]
if got != expected:
    sys.exit(f"chaos: expected scenarios {expected}, got {got}")
if not all(r["passed"] for r in results):
    sys.exit("chaos: a scenario reported passed=false")

report = {
    "date": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
    "go_version": os.environ["GO_VERSION"],
    "command": "go test ./internal/cluster/ -run TestChaos -count=1 -v (via bench/chaos.sh)",
    "partition_method": (
        "raft transport layer (hashicorp/raft in-memory transport "
        "disconnect, both directions); not toxiproxy, not iptables"
    ),
    "accounting_note": (
        "leases and acks are local to each node, so exactly-once "
        "completion is counted by draining the leader queue; every "
        "surviving replica is separately checked to hold each job "
        "exactly once"
    ),
    "results": results,
}
with open(out_path, "w") as f:
    json.dump(report, f, indent=2)
    f.write("\n")
for r in results:
    print(f"{r['scenario']}: passed recovery={r['recovery_ms']:.1f}ms "
          f"enqueued={r['jobs_enqueued']} completed={r['jobs_completed_exactly_once']} "
          f"lost={r['jobs_lost']} duplicates={r['duplicate_jobs']}")
print(f"wrote {out_path}")
PY
