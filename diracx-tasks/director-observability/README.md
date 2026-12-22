# Local observability for the director

An OpenTelemetry collector, Prometheus and Grafana, with the DiracX
dashboards of `diracx-charts` (including **DiracX Director**) provisioned.

```bash
docker compose -f diracx-tasks/director-observability/compose.yml up -d --wait
```

Start local-start **without** `--otel` (which starts its own printing
collector on the same port), and send the telemetry here instead:

```bash
export DIRACX_OTEL_ENABLED=true
export DIRACX_OTEL_PROTOCOL=grpc
export DIRACX_OTEL_GRPC_ENDPOINT=localhost:4317
export DIRACX_OTEL_GRPC_INSECURE=true
export DIRACX_OTEL_APPLICATION_NAME=diracx-local
export OTEL_METRIC_EXPORT_INTERVAL=5000   # see the metrics within seconds
pixi run -e default-gubbins local-start
```

- Grafana: <http://localhost:3001> (`GRAFANA_PORT`; 3000 is left to
    diracx-web), folder *DiracX* (anonymous admin: for
    local use only; the ports listen on 127.0.0.1).
- Prometheus: <http://localhost:9090>, e.g.
    `curl -s 'http://localhost:9090/api/v1/query?query=director_submissions_total'`.

`DIRACX_DASHBOARDS` names another dashboards folder (default:
`../../../diracx-charts/diracx/dashboards`, the charts checkout next to this
repository). Stop with `docker compose ... down`.
