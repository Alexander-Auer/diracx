# Director demo

One script brings up the director with everything around it, on one machine:

- two CEs: interCEde's integration stacks **htcondor** (an HTCondor-CE) and
    **ssh-slurm** (Slurm reached over SSH);
- DiracX (`local-start`) with the director enabled, serving both stacks with
    the example queue file `diracx-tasks/director-queues.example.yaml` (two
    director groups, `campus` and `hpc`);
- an OpenTelemetry collector, Prometheus and Grafana with the **DiracX
    Director** dashboard;
- the diracx-web dev server, if a diracx-web checkout is there;
- a few jobs: three pushed to the stacks, one that fails, two that only a
    pilot could take (so the director sends pilots).

## Prerequisites

- Docker with the compose plugin, and pixi.
- Next to this repository:
    - `intercede-for-diracx`: interCEde on branch `integration/diracx` (the
        stacks and the library the director uses);
    - `diracx-charts`: the dashboards (`diracx/dashboards/diracx-director.json`
        is on branch `feat/director-dashboard`);
    - optionally `diracx-web`
        (`git clone https://github.com/DIRACGrid/diracx-web`), and node 24 or
        newer (`NODE=/path/to/node` if it is not on the `PATH`; the
        `diracx-generate-client` pixi environment has one).
- Ports 8000 (API), 3000 (diracx-web), 3001 (Grafana), 9090 (Prometheus),
    4317/4318 (collector), and those of the stacks (9619, 2222) free.

## Start

From the repository root:

```bash
diracx-tasks/director-demo/up.sh
```

It starts each part in order and waits for it, then prints the URLs and the
commands below. Stacks or an observability stack that already run are used as
they are, and left running by `down.sh`. `DIRECTOR_INTERVAL=20` makes the
director cycle every 20 seconds instead of 30; `NO_WEB=1` skips diracx-web.

## Walk through it

The CLI commands run as the demo user through `in-env.sh` (it makes the token
on first use, in `.state/credentials.json`):

```bash
d() { pixi run -e default-gubbins diracx-tasks/director-demo/in-env.sh "$@"; }
```

1. **The queues.** `d dirac director queues`: each queue, its site, group,
    modes and limits, its back-off and its counts per status.
2. **The jobs.** `d dirac jobs search`: within a minute the three `push-*`
    jobs go Matched (*Submitted to CE*) then Done (*Execution Complete*), and
    `fail-htcondor` (`/bin/false`) ends Failed (*Payload failed at CE*). The
    two `pilot-bait` jobs stay waiting: no real pilot takes them.
3. **What the director sent.** `d dirac director submissions`: every pilot
    and pushed job, with its CE handle and status; `d dirac director summary`
    counts them per queue and status. Pilots go Submitted, Running, Done, and
    are purged at the CE once final.
4. **The pilots.** `d dirac pilots search`: the same pilots as DiracX's
    PilotAgentsDB records them.
5. **More work.** `d python demo.py submit 'jobs/push-*.jdl'` pushes three
    more jobs; watch them in the job search or in the web.
6. **Grafana**, <http://localhost:3001>, folder *DiracX*, dashboard
    **DiracX Director**: submissions per minute, refusals, active pilots and
    push jobs per queue and status, cycle duration, CE call latency and
    failures, status changes and purges. **DiracX Tasks** shows the director's
    tasks (`director:DirectorTickTask`, `...GroupCycleTask`,
    `...QueueCycleTask`) next to the others.
7. **Prometheus**, <http://localhost:9090>, e.g. the query
    `sum by (queue, status) (max by (vo, group, queue, mode, status) (director_active))`.
8. **diracx-web**, <http://localhost:3000/auth>. local-start has no identity
    provider, so the login button cannot work: open the browser's developer
    console on that page and paste the content of
    `diracx-tasks/director-demo/.state/web-login.js` (it stores the demo token
    in the page's session, as a login would, and opens the dashboard). The job
    monitor lists the jobs with their statuses; right-click a pushed job and
    choose *Get history* to see each step the director recorded (claimed,
    submitted to CE, running at CE, finished at CE, done). diracx-web has no
    pilot view yet.
9. **The API**, <http://localhost:8000/api/docs>: `/api/director/queues`,
    `/api/director/submissions/search` and `/summary`.

The logs are in `diracx-tasks/director-demo/.state/` (`local-start.log`
holds the API, the scheduler and the workers).

## Two workers (scaling check)

```bash
diracx-tasks/director-demo/scale-test.sh 30
```

starts a second worker next to local-start's medium one (both then take the
director's queue cycles of both groups), submits the push jobs every minute for
30 minutes, then
checks from the workers' logs that no queue was handled by two cycles at the
same time, and through the API that no pilot stamp, CE handle or job was
submitted twice (a job counts once per time DiracX rescheduled it). It prints
`PASS` or what failed, and keeps the result in `.state/scale-check.txt`. It
also fails when a queue's cycles all ran on one worker: no overlap would then
prove nothing.

The second worker is medium (`WORKER_SIZE` to change it): the director's
tasks are declared small, but DiracX sends a task started by another task
without its size, so the group and queue cycles land on the medium stream.

local-start's API restarts whenever a Python file of the repository changes
(`uvicorn --reload`); the feed skips a round when that happens, but do not
edit the code during the run.

## Stop

```bash
diracx-tasks/director-demo/down.sh
```

It kills the jobs still waiting (so no new pilot is sent), waits up to
`PURGE_TIMEOUT` seconds (300) for the director to finish and purge everything
it sent, so that no job is left at a CE, then stops what `up.sh` and
`scale-test.sh` started, and only that. It deletes the demo token; the logs
stay in `.state/`.

## When something goes wrong

- *Something already listens on port 8000*: another `local-start` runs; stop
    it first.
- *diracx-web skipped*: no checkout next to this repository, no node 24, or
    port 3000 taken; the rest of the demo works without it.
- A part does not become ready: its log is in `.state/`; run `down.sh`, which
    stops whatever did start.
- `down.sh` reports submissions not purged: the CE did not answer in time;
    their CE handles are printed, to remove the jobs at the CE by hand.
