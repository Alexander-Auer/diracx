#!/usr/bin/env bash
# Run a command against the demo's local-start, as its user:
#   pixi run -e default-gubbins diracx-tasks/director-demo/in-env.sh dirac director queues
# The first call writes a token to .state/credentials.json (mode 600); it is
# never printed.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
repo=$(cd "$here/../.." && pwd)
cd "$repo"

if [ ! -f .run-local-env ]; then
  echo "❌ local-start is not running (start the demo with up.sh)" >&2
  exit 1
fi
# shellcheck disable=SC1090
source "$(cat .run-local-env)"

# local-start names the API by the host name, which some machines resolve to
# IPv6 only while the API listens on 127.0.0.1
export DIRACX_URL=http://localhost:8000
export DIRACX_CREDENTIALS_PATH="$here/.state/credentials.json"
if [ ! -s "$DIRACX_CREDENTIALS_PATH" ]; then
  mkdir -p "$here/.state"
  (umask 077 && python tests/make_token_local.py "${DIRACX_SERVICE_AUTH_TOKEN_KEYSTORE#file://}" > /dev/null)
fi
cd "$here"
exec "$@"
