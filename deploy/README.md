# Observability

Run the server, then Prometheus and Grafana against it.

1. Start the queue server. It serves metrics at
   http://localhost:9090/metrics by default; pass
   `-metrics-addr` to change the address.
2. Start Prometheus with the scrape config in this folder:

       prometheus --config.file=deploy/prometheus/prometheus.yml

   If the server runs on another host or port, edit the target in
   prometheus.yml.
3. In Grafana, add Prometheus as a data source, then import
   deploy/grafana/dashboard.json.

Panels: enqueue, lease, ack, and nack rates; queue depth by state
(ready, leased, dead); dead-letter rate; lease expiration rate.
Metric names match internal/metrics exactly.
