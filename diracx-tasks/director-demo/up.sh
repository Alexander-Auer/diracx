#!/usr/bin/env bash
# Bring the director demo up, in order, waiting for each part:
#   1. the interCEde integration stacks htcondor and ssh-slurm (if not running)
#   2. the observability stack: collector, Prometheus, Grafana (if not running)
#   3. local-start with the director enabled, telemetry to the collector
#   4. a few jobs: pushed to each stack, one failing, two for pilots
#   5. the diracx-web dev server, if a diracx-web checkout and node >= 24 exist
# down.sh stops what this script started, and only that.
#
# Settings (environment): DIRECTOR_INTERVAL (seconds, default 30),
# INTERCEDE_DIR (default ../intercede-for-diracx), DIRACX_WEB_DIR (default
# ../diracx-web), NODE (a node >= 24 binary), NO_WEB=1 to skip diracx-web.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
intercede=${INTERCEDE_DIR:-$repo/../intercede-for-diracx}
web=${DIRACX_WEB_DIR:-$repo/../diracx-web}
observability=$repo/diracx-tasks/director-observability/compose.yml
state=$here/.state
interval=${DIRECTOR_INTERVAL:-30}

step() { printf '\n==> %s\n' "$*"; }
wait_for() { # NAME SECONDS COMMAND...
  local name=$1 timeout=$2
  shift 2
  local end=$((SECONDS + timeout))
  until "$@" > /dev/null 2>&1; do
    if [ "$SECONDS" -ge "$end" ]; then
      echo "❌ $name is not ready after ${timeout}s; see $state/*.log, then run down.sh"
      return 1
    fi
    sleep 2
  done
  echo "✅ $name is ready"
}
in_env() { (cd "$repo" && pixi run -e default-gubbins "$here/in-env.sh" "$@"); }
port_used() { curl -s -o /dev/null --max-time 2 "http://localhost:$1/"; }

if [ -e "$state/up" ]; then
  echo "The demo is already up (run down.sh first)."
  exit 1
fi
if port_used 8000; then
  echo "Something already listens on port 8000 (another local-start?): stop it first."
  exit 1
fi
mkdir -p "$state"
chmod 700 "$state"
touch "$state/started" # what down.sh stops, one line each

step "interCEde stacks (from $intercede)"
start_stack() { # NAME COMPOSE-FILE (relative to the interCEde checkout)
  if [ -n "$(cd "$intercede" && docker compose -f "$2" ps -q --status running 2> /dev/null)" ]; then
    echo "✅ $1 is already running: down.sh will leave it running"
    return
  fi
  echo "stack $2" >> "$state/started"
  (cd "$intercede" && BACKEND_VERSION=${BACKEND_VERSION:-latest} docker compose -f "$2" up -d --wait)
  echo "✅ $1 is up"
}
start_stack htcondor tests/integration/stacks/htcondor/compose.yml
start_stack ssh-slurm tests/integration/stacks/slurm/compose.yml

step "observability: collector, Prometheus, Grafana"
if [ -n "$(docker compose -f "$observability" ps -q --status running 2> /dev/null)" ]; then
  echo "✅ already running: down.sh will leave it running"
else
  echo "compose $observability" >> "$state/started"
  docker compose -f "$observability" up -d --wait
fi

step "local-start with the director (interval ${interval}s); log in $state/local-start.log"
(
  cd "$repo"
  export DIRACX_DIRECTOR_ENABLED=true
  export DIRACX_DIRECTOR_QUEUES_FILE="$repo/diracx-tasks/director-queues.example.yaml"
  export DIRACX_DIRECTOR_INTERVAL_SECONDS="$interval"
  export DIRACX_OTEL_ENABLED=true
  export DIRACX_OTEL_PROTOCOL=grpc
  export DIRACX_OTEL_GRPC_ENDPOINT=localhost:4317
  export DIRACX_OTEL_GRPC_INSECURE=true
  export DIRACX_OTEL_APPLICATION_NAME=diracx-local
  export OTEL_METRIC_EXPORT_INTERVAL=5000
  # A session of its own, so that down.sh can stop every process of it
  exec setsid bash -c 'echo $$ > "$0"; exec pixi run -e default-gubbins local-start' \
    "$state/local-start.pgid" > "$state/local-start.log" 2>&1 < /dev/null
) &
echo "group $state/local-start.pgid" >> "$state/started"
wait_for "the DiracX API" 300 curl -sf http://localhost:8000/api/health/ready
wait_for "local-start's environment" 60 test -f "$repo/.run-local-env"

step "jobs"
in_env python demo.py submit 'jobs/*.jdl'

web_url=""
if [ -n "${NO_WEB:-}" ]; then
  echo "NO_WEB is set: diracx-web skipped"
elif [ ! -f "$web/package.json" ]; then
  echo "No diracx-web checkout at $web: skipped (git clone https://github.com/DIRACGrid/diracx-web $web)"
elif port_used 3000; then
  echo "Port 3000 is taken: diracx-web skipped (DiracX only accepts the web app from localhost:3000)"
else
  node=""
  for candidate in "${NODE:-}" "$(command -v node || true)" "$repo"/.pixi/envs/*/bin/node; do
    if [ -n "$candidate" ] && [ -x "$candidate" ] &&
      [ "$("$candidate" -p 'process.versions.node.split(".")[0]' 2> /dev/null || echo 0)" -ge 24 ]; then
      node=$candidate
      break
    fi
  done
  if [ -z "$node" ]; then
    echo "No node >= 24 found (set NODE): diracx-web skipped"
  else
    step "diracx-web dev server (node $("$node" --version)); log in $state/web.log"
    export PATH="$(dirname "$node"):$PATH"
    if [ ! -d "$web/node_modules" ]; then
      (cd "$web" && CYPRESS_INSTALL_BINARY=0 HUSKY=0 npm ci --no-audit --no-fund)
    fi
    (
      cd "$web"
      export DIRACX_URL=http://localhost:8000 NEXT_TELEMETRY_DISABLED=1
      exec setsid bash -c 'echo $$ > "$0"; exec npm --prefix packages/diracx-web run dev -- --hostname localhost' \
        "$state/web.pgid" > "$state/web.log" 2>&1 < /dev/null
    ) &
    echo "group $state/web.pgid" >> "$state/started"
    wait_for "diracx-web" 300 curl -sf --max-time 120 http://localhost:3000/auth
    in_env python demo.py web-login "$state/web-login.js"
    web_url=http://localhost:3000
  fi
fi

touch "$state/up"
cli="pixi run -e default-gubbins diracx-tasks/director-demo/in-env.sh"
cat << EOF

The director demo is up. From $repo:

  Grafana      http://localhost:3001  (dashboard "DiracX Director", folder DiracX)
  Prometheus   http://localhost:9090
  API          http://localhost:8000/api/docs
EOF
if [ -n "$web_url" ]; then
  cat << EOF
  diracx-web   $web_url/auth, then in the browser console paste the content of
               $state/web-login.js
               (local-start has no identity provider: this stores the demo token)
EOF
fi
cat << EOF

  $cli dirac director queues
  $cli dirac director submissions
  $cli dirac director summary
  $cli dirac jobs search
  $cli dirac pilots search
  $cli python demo.py submit 'jobs/push-*.jdl'

Two workers for a while, then the checks:  diracx-tasks/director-demo/scale-test.sh 30
Stop everything this script started:     diracx-tasks/director-demo/down.sh
EOF
