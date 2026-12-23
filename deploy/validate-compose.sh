#!/bin/sh
# Validate the Docker Compose cluster wiring without starting it.
#
# Checks that docker-compose.yml, the Prometheus scrape config, and
# the Grafana provisioning agree with each other: the three node
# services, their peer list, published ports, named volumes, scrape
# targets, and the dashboard datasource UID. When Docker is available
# it also runs `docker compose config -q`, which is the authoritative
# Compose syntax check. Without Docker the structural checks still
# run and the script says the Docker check was skipped.
#
# Usage: sh deploy/validate-compose.sh
set -eu
cd "$(dirname "$0")/.."

python3 - <<'PY'
import json
import pathlib
import re
import sys

root = pathlib.Path(".")
failures = []

def check(cond, message):
    print(("ok   " if cond else "FAIL ") + message)
    if not cond:
        failures.append(message)

def read(path):
    p = root / path
    check(p.is_file(), f"{path} exists")
    return p.read_text() if p.is_file() else ""

compose = read("docker-compose.yml")
dockerfile = read("Dockerfile")
prom = read("deploy/prometheus/prometheus-compose.yml")
datasource = read("deploy/grafana/provisioning/datasources/prometheus.yml")
provider = read("deploy/grafana/provisioning/dashboards/dashboards.yml")
dashboard_text = read("deploy/grafana/dashboard.json")

nodes = ["node1", "node2", "node3"]
for svc in nodes + ["prometheus", "grafana"]:
    check(re.search(rf"^  {svc}:$", compose, re.M) is not None,
          f"compose defines service {svc}")

peers = "node1=node1:7000,node2=node2:7000,node3=node3:7000"
check(peers in compose, "compose peer list names all three nodes on port 7000")
for i, node in enumerate(nodes, start=1):
    check(f'"-node-id", "{node}"' in compose, f"{node} runs with its own -node-id")
    check(f'"-raft-addr", "{node}:7000"' in compose, f"{node} raft address matches the peer list")
    check(f'"{9090 + i}:9090"' in compose, f"{node} HTTP published on host port {9090 + i}")
    check(f"{node}-data:/data" in compose, f"{node} has a named data volume")
    check(f'"{node}:9090"' in prom, f"prometheus scrapes {node}:9090")

check("prom/prometheus" in compose, "prometheus service uses the Prometheus image")
check("grafana/grafana" in compose, "grafana service uses the Grafana image")
check("prometheus-compose.yml:/etc/prometheus/prometheus.yml" in compose,
      "prometheus mounts the compose scrape config")
check("provisioning:/etc/grafana/provisioning" in compose,
      "grafana mounts provisioning")
check("dashboard.json:/var/lib/grafana/dashboards/dashboard.json" in compose,
      "grafana mounts the dashboard JSON")
check("url: http://prometheus:9090" in datasource,
      "grafana datasource points at the prometheus service")
check("/var/lib/grafana/dashboards" in provider,
      "grafana dashboard provider reads the mounted dashboard folder")
check("./cmd/server" in dockerfile, "Dockerfile builds cmd/server")

try:
    dashboard = json.loads(dashboard_text)
    check(True, "dashboard.json is valid JSON")
except json.JSONDecodeError as e:
    dashboard = {}
    check(False, f"dashboard.json is valid JSON ({e})")

uids = set(re.findall(r'"uid":\s*"([^"]+)"', dashboard_text))
check("uid: prometheus" in datasource and "prometheus" in uids,
      "grafana datasource UID matches the dashboard datasource UID")

if failures:
    print(f"\n{len(failures)} check(s) failed")
    sys.exit(1)
print("\nstructural checks passed")
PY

if command -v docker >/dev/null 2>&1 && docker compose version >/dev/null 2>&1; then
    docker compose config -q
    echo "ok   docker compose config -q"
else
    echo "skip docker compose config -q (docker not available here)"
fi
