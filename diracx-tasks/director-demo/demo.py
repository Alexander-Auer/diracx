"""Helpers of the director demo, through the DiracX client (and, for ``contend``, the tasks broker).

Run inside the local-start environment (``up.sh`` and ``down.sh`` do), with
``DIRACX_URL`` and ``DIRACX_CREDENTIALS_PATH`` set:

    python demo.py submit jobs/*.jdl     submit JDL files, one batch per Site / no Site
    python demo.py feed MINUTES EVERY    submit the push jobs of jobs/ every EVERY seconds
    python demo.py contend QUEUE [N]     send N (4) cycles of one queue at once, through
                                         the tasks broker, to put the queue's lock to the test
    python demo.py kill-waiting          kill the demo's Received and Waiting jobs
    python demo.py wait-purged SECONDS   wait until the director purged every submission
    python demo.py check LOG [LOG...]    the scaling checks (no queue handled twice at
                                         once, no stamp, handle or job submitted twice)
    python demo.py web-login OUT         write a snippet that logs diracx-web in (mode 600)

Tokens are never printed: ``web-login`` writes the snippet to a file only.
"""

from __future__ import annotations

import ast
import asyncio
import base64
import json
import os
import re
import sys
import time
from collections import Counter, defaultdict
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path
from typing import Any

from diracx.client.aio import AsyncDiracClient

HERE = Path(__file__).parent
SCOPE = "vo:diracAdmin group:admin"


def _body(body: dict[str, Any]) -> BytesIO:
    return BytesIO(json.dumps(body).encode())


async def _submissions(
    api: Any, search: list[dict[str, Any]] | None = None
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    page = 1
    while True:
        found = await api.director.search_submissions(
            _body(
                {
                    "search": search or [],
                    "parameters": [
                        "SubmissionID",
                        "Kind",
                        "Queue",
                        "JobID",
                        "PilotStamp",
                        "HandleKey",
                        "Status",
                        "Purged",
                        "Created",
                    ],
                }
            ),
            page=page,
            per_page=10000,
        )
        rows.extend(found)
        if len(found) < 10000:
            return rows
        page += 1


async def _jobs(
    api: Any, search: list[dict[str, Any]], parameters: list[str]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    page = 1
    while True:
        found = await api.jobs.search(
            parameters=parameters, search=search or None, page=page, per_page=10000
        )
        rows.extend(found)
        if len(found) < 10000:
            return rows
        page += 1


async def submit(paths: list[str]) -> list[int]:
    """Submit JDL files: those with a Site and those without in separate calls.

    A batch mixing both is stored wrongly by DiracX (the columns of the first
    JDL are used for every row), so they are never mixed.
    """
    files = [
        found
        for pattern in paths
        for found in (
            [Path(pattern)] if Path(pattern).exists() else sorted(HERE.glob(pattern))
        )
    ]
    jdls = [f.read_text() for f in files]
    batches = [
        [j for j in jdls if re.search(r"\bSite\s*=", j)],
        [j for j in jdls if not re.search(r"\bSite\s*=", j)],
    ]
    ids: list[int] = []
    async with AsyncDiracClient() as api:
        for batch in batches:
            if batch:
                ids.extend(job.job_id for job in await api.jobs.submit_jdl_jobs(batch))
    print("submitted jobs", ids)
    return ids


async def feed(minutes: float, every: float) -> None:
    """Submit the push jobs of ``jobs/`` (the ones with a Site) every ``every`` s."""
    pushed = ["jobs/push-*.jdl"]
    end = time.monotonic() + minutes * 60
    rounds = missed = 0
    while time.monotonic() < end:
        try:
            await submit(pushed)
            rounds += 1
        except Exception as exc:
            # local-start's API restarts when a Python file of the repository
            # changes (uvicorn --reload): skip this round, not the whole feed
            missed += 1
            print(
                f"feed: a round failed ({type(exc).__name__}), trying again in {every:.0f}s"
            )
        await asyncio.sleep(min(every, max(0.0, end - time.monotonic())))
    print(f"feed: {rounds} rounds submitted, {missed} failed")


async def contend(queue: str, count: int) -> None:
    """Send ``count`` cycles of one queue at the same moment, to put its lock to the test.

    They go to the stream the director's cycles use (normal, medium: see
    README.md), so that every free worker takes one at once. One holds the
    queue's lock; the others find it taken and are retried later, when they
    skip themselves (the queue ran recently). ``check`` then counts the retries.
    """
    from diracx.logic.director import load_queues
    from diracx.tasks.plumbing.broker import RedisStreamBroker
    from diracx.tasks.plumbing.broker.models import submit_task

    q = load_queues(Path(os.environ["DIRACX_DIRECTOR_QUEUES_FILE"])).queue(queue)
    broker = RedisStreamBroker(url=os.environ["DIRACX_TASKS_REDIS_URL"])
    await broker.startup()
    try:
        ids = await asyncio.gather(
            *(
                submit_task(
                    broker=broker,
                    task_name="director:DirectorQueueCycleTask",
                    task_args=[q.vo, q.group, q.name],
                    labels={"priority": "normal", "size": "medium"},
                )
                for _ in range(count)
            )
        )
    finally:
        await broker.shutdown()
    print(f"sent {len(ids)} cycles of {queue} at once")


async def kill_waiting() -> None:
    """Kill the Received and Waiting jobs, so that no new pilot is sent."""
    async with AsyncDiracClient() as api:
        found = await _jobs(
            api,
            [
                {
                    "parameter": "Status",
                    "operator": "in",
                    "values": ["Received", "Waiting"],
                }
            ],
            ["JobID"],
        )
        ids = [row["JobID"] for row in found]
        if ids:
            now = datetime.now(UTC).isoformat()
            await api.jobs.set_job_statuses(
                _body(
                    {
                        str(i): {
                            now: {
                                "Status": "Killed",
                                "MinorStatus": "Killed by the demo's down.sh",
                                "Source": "director-demo",
                            }
                        }
                        for i in ids
                    }
                )
            )
    print("killed jobs", ids)


async def wait_purged(seconds: float) -> int:
    """Wait until every submission is purged at its CE; return how many are left."""
    deadline = time.monotonic() + seconds
    async with AsyncDiracClient() as api:
        while True:
            left = [r for r in await _submissions(api) if not r["Purged"]]
            if not left or time.monotonic() > deadline:
                break
            print(
                f"waiting for the director to finish and purge {len(left)} submission(s)..."
            )
            await asyncio.sleep(10)
    if left:
        print("NOT purged in time (purge them at the CE by hand):")
        for row in left:
            print(f"  {row['Queue']} {row['Kind']} {row['Status']} {row['HandleKey']}")
    else:
        print("every submission is final and purged at its CE")
    return len(left)


CYCLE = re.compile(
    r"(?:\[(?P<proc>[\w-]+)\s*\]\s+\[[\d:]+\]\s+)?(?P<at>\d{4}-\d\d-\d\dT[\d:.]+Z)\s+INFO\s+"
    r"diracx\.tasks\.director\.tasks: Director cycle of (?P<queue>\S+): (?P<summary>\{.*\}) \[task\."
)
RETRY = re.compile(r"Scheduled retry \d+ for task director:DirectorQueueCycleTask")


def cycles_from_logs(paths: list[str]) -> list[dict[str, Any]]:
    """Read the queue cycles from worker logs: queue, worker, start and end."""
    cycles = []
    for path in paths:
        for line in Path(path).read_text(errors="replace").splitlines():
            m = CYCLE.search(line)
            if not m:
                continue
            summary = ast.literal_eval(m["summary"])
            end = datetime.strptime(m["at"], "%Y-%m-%dT%H:%M:%S.%fZ").replace(
                tzinfo=UTC
            )
            cycles.append(
                {
                    "queue": m["queue"],
                    "worker": f"{Path(path).name}:{m['proc'] or 'worker'}",
                    "start": end - timedelta(seconds=summary.get("duration_s", 0)),
                    "end": end,
                }
            )
    return cycles


def overlaps(
    cycles: list[dict[str, Any]],
) -> list[tuple[dict[str, Any], dict[str, Any]]]:
    """Return the pairs of cycles of one queue that ran at the same time."""
    found = []
    by_queue: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for cycle in cycles:
        by_queue[cycle["queue"]].append(cycle)
    for runs in by_queue.values():
        runs.sort(key=lambda c: c["start"])
        latest = None
        for cycle in runs:
            if latest is not None and cycle["start"] < latest["end"]:
                found.append((latest, cycle))
            if latest is None or cycle["end"] > latest["end"]:
                latest = cycle
    return found


async def check(logs: list[str]) -> int:
    """Run the scaling checks; return the number of problems found."""
    problems = 0
    cycles = cycles_from_logs(logs)
    retries = sum(len(RETRY.findall(Path(p).read_text(errors="replace"))) for p in logs)
    per = Counter((c["queue"], c["worker"]) for c in cycles)
    print(f"queue cycles run: {len(cycles)}")
    for (queue, worker), n in sorted(per.items()):
        print(f"  {queue:16} {worker:32} {n}")
    print(
        f"queue cycles that found the queue's lock taken and were retried later: {retries}"
    )
    workers: dict[str, set[str]] = defaultdict(set)
    for cycle in cycles:
        workers[cycle["queue"]].add(cycle["worker"])
    alone = sorted(q for q, w in workers.items() if len(w) < 2)
    if not cycles or alone:
        # Without two workers on a queue, no overlap proves nothing
        print(f"queues whose cycles all ran on one worker: {alone or 'every queue'}")
        problems += max(1, len(alone))
    clash = overlaps(cycles)
    print(f"cycles of one queue running at the same time: {len(clash)}")
    for a, b in clash[:10]:
        print(
            f"  {a['queue']}: {a['worker']} {a['start']:%H:%M:%S.%f}-{a['end']:%H:%M:%S.%f}"
            f" and {b['worker']} {b['start']:%H:%M:%S.%f}-{b['end']:%H:%M:%S.%f}"
        )
    problems += len(clash)

    async with AsyncDiracClient() as api:
        rows = await _submissions(api)
        jobs = {
            r["JobID"]: r for r in await _jobs(api, [], ["JobID", "RescheduleCounter"])
        }
        pilots = await api.pilots.search(
            parameters=["PilotStamp"], search=None, page=1, per_page=10000
        )
    print(f"submissions: {len(rows)} ({Counter(r['Kind'] for r in rows)})")
    stamps = Counter(r["PilotStamp"] for r in rows if r["PilotStamp"])
    handles = Counter(r["HandleKey"] for r in rows if r["HandleKey"])
    twice_stamp = [s for s, n in stamps.items() if n > 1]
    twice_handle = [h for h, n in handles.items() if n > 1]
    # A pushed job is pushed again only after DiracX rescheduled it
    pushes = Counter(r["JobID"] for r in rows if r["Kind"] == "push")
    twice_job = [
        j
        for j, n in pushes.items()
        if n > 1 + int(jobs.get(j, {}).get("RescheduleCounter") or 0)
    ]
    pilot_stamps = Counter(p["PilotStamp"] for p in pilots)
    twice_pilot = [s for s, n in pilot_stamps.items() if n > 1]
    print(
        f"pilot stamps used twice in DirectorSubmissions: {len(twice_stamp)} {twice_stamp[:5]}"
    )
    print(f"CE handles used twice: {len(twice_handle)} {twice_handle[:5]}")
    print(f"jobs pushed more often than rescheduled: {len(twice_job)} {twice_job[:5]}")
    print(f"pilot stamps twice in PilotAgentsDB: {len(twice_pilot)} {twice_pilot[:5]}")
    problems += len(twice_stamp) + len(twice_handle) + len(twice_job) + len(twice_pilot)
    print("PASS" if problems == 0 else f"FAIL: {problems} problem(s)")
    return problems


def web_login(out: str) -> None:
    """Write a snippet that stores the demo token in diracx-web's session.

    local-start has no identity provider, so diracx-web cannot log in through
    it; pasting this in the browser console of http://localhost:3000/auth
    does what a login would. The token is written to ``out`` only (mode 600).
    """
    creds = json.loads(Path(os.environ["DIRACX_CREDENTIALS_PATH"]).read_text())
    token = creds["access_token"]
    part = token.split(".")[1]
    payload = json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
    tokens = {
        "accessToken": token,
        "tokenType": "Bearer",
        "scope": SCOPE,
        "issuedAt": payload.get("iat", int(time.time())),
        "expiresAt": payload["exp"],
        "accessTokenPayload": payload,
        "idTokenPayload": None,
    }
    login = {"callbackPath": "/", "extras": None, "scope": SCOPE}
    snippet = (
        "(() => {\n"
        f"  const scope = {json.dumps(SCOPE)};\n"
        "  sessionStorage.setItem('oidcScope', JSON.stringify(scope));\n"
        f"  sessionStorage.setItem('oidc.' + scope, JSON.stringify({{tokens: {json.dumps(tokens)}}}));\n"
        f"  sessionStorage.setItem('oidc.login.' + scope, JSON.stringify({json.dumps(login)}));\n"
        "  location.href = '/';\n"
        "})();\n"
    )
    fd = os.open(out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        f.write(snippet)
    print(
        f"wrote the diracx-web login snippet to {out} (token of {len(token)} characters)"
    )


def main(argv: list[str]) -> int:
    """Run one command of the demo; return the exit status."""
    if not argv:
        print(__doc__)
        return 2
    command, args = argv[0], argv[1:]
    if command == "submit":
        asyncio.run(submit(args))
    elif command == "feed":
        asyncio.run(feed(float(args[0]), float(args[1])))
    elif command == "contend":
        asyncio.run(contend(args[0], int(args[1]) if len(args) > 1 else 4))
    elif command == "kill-waiting":
        asyncio.run(kill_waiting())
    elif command == "wait-purged":
        return 1 if asyncio.run(wait_purged(float(args[0]))) else 0
    elif command == "check":
        return 1 if asyncio.run(check(args)) else 0
    elif command == "web-login":
        web_login(args[0])
    else:
        print(__doc__)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
