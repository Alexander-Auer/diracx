#!/usr/bin/env bash
# Stop what up.sh (and scale-test.sh) started, and only that, after the
# director finished and purged every job it sent: no job is left at a CE.
#   PURGE_TIMEOUT: seconds to wait for the purges (default 300)
set -uo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
intercede=${INTERCEDE_DIR:-$repo/../intercede-for-diracx}
state=$here/.state
status=0

if [ ! -f "$state/started" ]; then
  echo "Nothing to stop: up.sh has not run (no $state/started)."
  exit 0
fi

stop_group() { # PGID-FILE: SIGINT to the process group, then TERM, then KILL
  local file=$1 group signal
  [ -s "$file" ] || return 0
  group=$(cat "$file")
  for signal in INT TERM KILL; do
    kill -0 -- "-$group" 2> /dev/null || break
    echo "  stopping process group $group ($(basename "$file" .pgid)) with SIG$signal"
    kill "-$signal" -- "-$group" 2> /dev/null
    for _ in $(seq 1 20); do
      kill -0 -- "-$group" 2> /dev/null || break
      sleep 1
    done
  done
  rm -f "$file"
}

if curl -sf --max-time 5 http://localhost:8000/api/health/ready > /dev/null; then
  echo "==> no new work: killing the Received and Waiting jobs"
  (cd "$repo" && pixi run -e default-gubbins "$here/in-env.sh" python demo.py kill-waiting) || status=1
  echo "==> waiting for the director to finish and purge what it sent"
  (cd "$repo" && pixi run -e default-gubbins "$here/in-env.sh" python demo.py wait-purged "${PURGE_TIMEOUT:-300}") || status=1
else
  echo "The API is not answering: purges not checked; look at the CEs for leftover jobs."
  status=1
fi

echo "==> stopping"
# The second worker of scale-test.sh, the web dev server, then local-start
stop_group "$state/worker-2.pgid"
tac "$state/started" | while read -r kind target; do
  case $kind in
    group) stop_group "$target" ;;
    compose) docker compose -f "$target" down ;;
    stack) (cd "$intercede" && docker compose -f "$target" down) ;;
  esac
done

# The token and the web login snippet go; the logs stay in .state
rm -f "$state/credentials.json" "$state/web-login.js" "$state/started" "$state/up"
if [ "$status" -eq 0 ]; then
  echo "Done. Logs kept in $state."
else
  echo "Done, with problems above. Logs kept in $state."
fi
exit "$status"
