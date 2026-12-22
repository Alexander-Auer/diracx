#!/usr/bin/env bash
# The scaling check, on a demo started by up.sh: a second worker next to
# local-start's (so two workers take the director's tasks of both groups),
# push jobs fed every minute for MINUTES (default 30), then the checks:
#   - no queue handled by two cycles at the same time (from the workers' logs)
#   - no pilot stamp, CE handle or job submitted twice (through the API)
# The second worker keeps running until down.sh.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
state=$here/.state
minutes=${1:-30}
in_env() { (cd "$repo" && pixi run -e default-gubbins "$here/in-env.sh" "$@"); }

if [ ! -e "$state/up" ]; then
  echo "Start the demo first: up.sh"
  exit 1
fi

# Medium, like the local-start worker that runs the director's cycles: the
# director's tasks are declared small, but a task started by another task
# (BaseTask.schedule) is sent without its size and lands on the medium stream.
size=${WORKER_SIZE:-medium}
if [ ! -s "$state/worker-2.pgid" ]; then
  echo "==> a second $size worker; log in $state/worker-2.log"
  (
    cd "$repo"
    exec setsid bash -c 'echo $$ > "$1"; exec pixi run -e default-gubbins local-tasks worker --worker-size "$0" --max-concurrent-tasks 2' \
      "$size" "$state/worker-2.pgid" > "$state/worker-2.log" 2>&1 < /dev/null
  ) &
  sleep 5
fi

echo "==> jobs for the pilots, and push jobs every minute for $minutes minutes"
in_env python demo.py submit 'jobs/pilot-bait-*.jdl'
in_env python demo.py feed "$minutes" 60

echo "==> one more director interval, for the last jobs to be sent"
sleep "${DIRECTOR_INTERVAL:-30}"

echo "==> checks"
in_env python demo.py check "$state/local-start.log" "$state/worker-2.log" | tee "$state/scale-check.txt"
