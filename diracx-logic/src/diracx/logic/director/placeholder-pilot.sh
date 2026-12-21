#!/bin/sh
# The placeholder pilot the DiracX director sends until the real pilot exists.
#
# It proves the plumbing, not the pilot: it starts where the CE runs it, has
# its own stamp and its own secret, can build its own Python independently of
# the site's, and can reach DiracX. It follows the pilot contract
# (docs/dev/explanations/director.md):
#
#   DIRACX_PILOT_STAMP     its stamp
#   pilot.secret           its secret, a file in the working directory, mode 0600
#   DIRACX_URL             where DiracX is (optional)
#   DIRACX_VO, DIRACX_SITE, DIRACX_CE, DIRACX_QUEUE
#   DIRACX_PILOT_WALLTIME  its time limit in seconds (optional)
#
# Placeholder-only knobs: PILOT_SLEEP (seconds to stay Running, default 20),
# PILOT_OFFLINE=1 (skip building Python: no outbound network), PILOT_EXIT
# (exit code, default 0, to test Failed).
#
# It never prints its secret: only the secret's length and mode.

set -u

echo "== DiracX placeholder pilot"
echo "stamp:    ${DIRACX_PILOT_STAMP:-<none>}"
echo "vo:       ${DIRACX_VO:-<none>}"
echo "site:     ${DIRACX_SITE:-<none>}"
echo "ce:       ${DIRACX_CE:-<none>} (queue ${DIRACX_QUEUE:-<none>})"
echo "host:     $(hostname 2>/dev/null || echo unknown)"
echo "system:   $(uname -a)"
echo "workdir:  $(pwd)"
echo "walltime: ${DIRACX_PILOT_WALLTIME:-<unset>}"

if [ -f pilot.secret ]; then
    size=$(wc -c < pilot.secret | tr -d ' ')
    mode=$(stat -c %a pilot.secret 2>/dev/null || echo "?")
    echo "secret:   ${size} bytes, mode ${mode}"
    if [ "$mode" != "600" ]; then
        echo "secret:   WRONG MODE, expected 600" >&2
        exit 3
    fi
else
    echo "secret:   missing" >&2
    exit 2
fi

if [ "${PILOT_OFFLINE:-0}" = "1" ]; then
    echo "python:   not built (PILOT_OFFLINE=1)"
else
    # The part the real new pilot keeps: its own Python, whatever the site has
    echo "python:   building with uv"
    if command -v curl > /dev/null 2>&1; then
        curl -LsSf https://astral.sh/uv/install.sh \
            | env UV_INSTALL_DIR="$PWD/.uv" INSTALLER_NO_MODIFY_PATH=1 sh > uv-install.log 2>&1
    fi
    if [ -x "$PWD/.uv/uv" ]; then
        "$PWD/.uv/uv" python install 3.12 > uv-python.log 2>&1 \
            && "$PWD/.uv/uv" venv --python 3.12 .venv > uv-venv.log 2>&1 \
            && echo "python:   $(.venv/bin/python --version 2>&1)" \
            || echo "python:   uv could not build it (see uv-*.log)"
    else
        echo "python:   uv could not be downloaded"
    fi
fi

if [ -n "${DIRACX_URL:-}" ] && command -v curl > /dev/null 2>&1; then
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 10 "${DIRACX_URL}/api/health/live" || true)
    echo "diracx:   ${DIRACX_URL} answered ${code:-nothing}"
fi

sleep "${PILOT_SLEEP:-20}"
echo "== done"
exit "${PILOT_EXIT:-0}"
