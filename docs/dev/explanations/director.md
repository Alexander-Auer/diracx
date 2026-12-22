# The director

The director sends work to computing elements (CEs): **pilots**, as DIRAC's SiteDirector does, and **push jobs**, as DIRAC's PushJobAgent does. It keeps their status up to date, collects what they leave, and removes them from the CE when they are finished. It talks to CEs only through [interCEde](https://github.com/DIRACGrid/interCEde), a library that gives one API to HTCondor-CE, ARC, SSH batch systems and clouds.

This page explains how it works and why it is built this way. To run it, see [Run the director](../../admin/how-to/run-the-director.md).

## One component, two work sources

Pilots and push jobs need the same machinery: decide how much a queue can take, submit copies, follow their status, collect, purge, and stay within limits when a CE misbehaves. Only what is sent and what happens in DiracX differ. So there is one **engine**, which runs one *cycle* of one queue, and two **work sources** that answer what the engine cannot know:

| Question                             | `PilotSource`                                                | `PushSource`                                                          |
| ------------------------------------ | ------------------------------------------------------------ | --------------------------------------------------------------------- |
| How much is there to send?           | Jobs of the queue's VO waiting for the queue's site or `ANY` | Jobs of the queue's VO waiting for exactly the queue's site           |
| What is one copy?                    | The queue's pilot bundle, with a stamp and a secret per copy | A wrapper script running the job's `Executable` and `Arguments`       |
| What to do in DiracX when it is sent | Register the pilot in `PilotAgentsDB`                        | Claim the job, move it to `Matched`                                   |
| ... when its status changes          | Update the pilot's status                                    | Update the job's status (see [the status mapping](#statuses))         |
| ... when it is finished              | Nothing more                                                 | Store its output (`StandardOutput` job parameter), then end it `Done` |

A queue's `modes` say which sources serve it. When a queue serves both, push jobs are planned first, and pilots take the room that is left.

## Where the code is

| Package          | What                                                                                                                                                                                  |
| ---------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `diracx-core`    | `DirectorSettings` (`DIRACX_DIRECTOR_*`), the queue file's model (`diracx.core.models.director`)                                                                                      |
| `diracx-db`      | `DirectorSubmissionsDB`: one row per copy sent, and the state of each queue                                                                                                           |
| `diracx-logic`   | `compute/`: **the only code that imports interCEde** (adapter, credential provider). `director/`: the queue file loader, the engine, the two work sources, the queries behind the API |
| `diracx-tasks`   | `director/`: the three tasks, their telemetry, the `DIRECTOR_QUEUE` lock type                                                                                                         |
| `diracx-routers` | `/api/director/queues`, `/api/director/submissions/search` and `/summary`                                                                                                             |
| `diracx-cli`     | `dirac director queues / submissions / summary`, `dirac pilots search / summary`                                                                                                      |

`diracx-logic/compute` wraps interCEde in DiracX types (`CEConnection`, `StoredHandle`, `SubmissionStatus`, `CEError`), so that a change in interCEde's API changes that package and nothing else. A backend is opened for one cycle of one queue and closed at its end: nothing stays open between tasks.

## Tasks, locks and scaling

```mermaid
flowchart LR
  S[scheduler] -->|every interval, per VO| T[DirectorTickTask]
  T -->|one per director group of the VO| G[DirectorGroupCycleTask]
  G -->|one per queue of the group| Q[DirectorQueueCycleTask]
  Q -->|holds MutexLock DIRECTOR_QUEUE, queue| E[engine: one cycle]
```

- `DirectorTickTask` is a `PeriodicVoAwareBaseTask`: the scheduler starts one per VO every `DIRACX_DIRECTOR_INTERVAL_SECONDS`. It also refreshes the gauges (see [Telemetry](#telemetry)).
- **Director groups** are logical: they partition the queues for configuration, logs and metrics. Any worker runs any group's tasks.
- `DirectorQueueCycleTask` holds `MutexLock(DIRECTOR_QUEUE, <queue>)`: **a queue is never handled by two cycles at once**, however many workers run. A cycle that found the lock taken is retried later by the worker; when it runs, it skips itself if the queue had a cycle less than half an interval ago (`{"skipped": "ran recently"}`).
- The work spreads over all workers, and a slow CE delays only its own queue's cycle.
- The three tasks are declared `small`, but only the tick is started by the scheduler, which sends a task's priority and size. The group and queue cycles are started with `BaseTask.schedule()`, which sends neither, so they run on the `normal` priority, `medium` size stream: medium workers run them.

Workers dedicated to one group (for example on the only host that can reach a site's SSH gateway) would need DiracX's broker to route tasks to particular workers, which it does not do yet.

## One cycle

The engine (`diracx.logic.director.engine.run_queue_cycle`), under the queue's lock:

1. **Back off?** After a whole CE call failed, the queue is skipped for `DIRACX_DIRECTOR_FAILED_QUEUE_CYCLES` cycles.
2. **Clean up** `Reserved` rows older than `DIRACX_DIRECTOR_STALE_RESERVED_SECONDS` that a crashed cycle left behind.
3. **Monitor**: one `get_status` for all the queue's submissions that are not final. Changes go to the work source, then to the table. A submission `Unknown` for longer than `DIRACX_DIRECTOR_UNKNOWN_GRACE_SECONDS` becomes `Aborted`.
4. **Finish**: finished submissions go to their work source (a push job's output is collected), then are **purged** at the CE, once, and marked purged.
5. **Room**: `min(max_total - active, max_waiting - waiting)`, counted from the table: interCEde has no "free slots" call, and DIRAC's SiteDirector falls back to the same count.
6. **Work**: each source says how much it has, capped by the room and `max_per_cycle`.
7. **Reserve**: one `Reserved` row per copy, **committed before the CE is called**, so that a crash between the CE call and the bookkeeping leaves a row to find.
8. **Submit**, then record each copy's CE handle, or close the rows of the copies the CE refused.

A whole CE call failing (the CE unreachable, a credential missing) stops the cycle and backs the queue off; one copy refused is recorded as refused and the cycle goes on.

## The table

`DirectorSubmissions` has one row per copy sent: its kind (`pilot` or `push`), queue, group, VO, site, the job (push) or pilot stamp (pilot), its status and since when, the CE handle (`HandleKey`, a short unique key, and `Handle`, interCEde's handle as JSON), a reason, whether it was purged. Two columns are never shown by the API: `Handle` (it may name CE internals) and `SecretHash` (a SHA-256 of the pilot's secret; the secret itself is never stored).

`ClaimKey` is unique: a push job is claimed as `push:<job id>:<reschedule counter>` before it is sent, so two cycles (of two queues, or after a crash) cannot push the same job twice. The claim is released when the row is purged, and a job DiracX rescheduled gets a new key. A job killed or matched elsewhere while it was claimed is released instead of sent.

`DirectorQueueState` holds, per queue, the last cycle, the consecutive CE failures, the back-off left and the last error.

## Statuses

interCEde uses DIRAC's pilot status names, so a submission's status is a pilot's status. For push jobs:

| Submission | Job status                                          | Minor status                            |
| ---------- | --------------------------------------------------- | --------------------------------------- |
| Submitted  | `Matched`                                           | Submitted to CE                         |
| Waiting    | `Matched`                                           | Waiting at CE                           |
| Running    | `Running`                                           | Running at CE                           |
| Done       | `Completing`, then `Done` once the output is stored | Finished at CE, then Execution Complete |
| Failed     | `Failed`                                            | Payload failed at CE                    |
| Aborted    | rescheduled                                         | Aborted by CE                           |
| Unknown    | unchanged                                           |                                         |

A short job may finish between two cycles: when the director sees `Done` for a job still `Matched`, it records `Running` first, so the history shows that the job ran.

The director writes several status steps in one cycle (claimed, submitted; running, completing, done). `JobLoggingDB` orders them by time **rounded to the millisecond** and refuses an update older than the latest, so the steps are stamped with the wall clock, at least 1 ms apart (`CycleContext.stamp`). The cycle's own `now` is not used for them: rescheduling stamps its records with the wall clock, and a cycle's earlier `now` would then lose against them.

## Pilots, and the pilot contract

The pilot the director sends is configuration, not code: a queue names a **pilot bundle** in the queue file (a script, arguments, environment). DiracX ships one, `builtin:placeholder` (`diracx/logic/director/placeholder-pilot.sh`), which proves the plumbing: it prints where it runs, checks its secret, can build its own Python with `uv` (unless `PILOT_OFFLINE=1`), sleeps `PILOT_SLEEP` seconds and exits `PILOT_EXIT`. Replacing it with the real pilot is a change of the queue file.

What the director gives every pilot it starts:

| Given                    | How                                                                                  |
| ------------------------ | ------------------------------------------------------------------------------------ |
| Its stamp                | Environment variable `DIRACX_PILOT_STAMP` (32 hexadecimal characters, unique)        |
| Its secret               | A file `pilot.secret` in its working directory (32 random bytes), only for that copy |
| Where DiracX is          | `DIRACX_URL`, when `DIRACX_DIRECTOR_DIRACX_URL` is set                               |
| Its VO, site, CE, queue  | `DIRACX_VO`, `DIRACX_SITE`, `DIRACX_CE`, `DIRACX_QUEUE`                              |
| Its time limit           | The queue's `resources.wall_time_s`, passed to the CE, and `DIRACX_PILOT_WALLTIME`   |
| The bundle's environment | As the queue file gives it                                                           |

What the pilot promises: it exits when it has nothing left to do; its exit code says whether it worked; it never writes its secret to stdout or stderr.

## Telemetry

The engine does not depend on OpenTelemetry: it reports through a `CycleObserver` protocol, which the task implements (`diracx.tasks.director.telemetry.OtelObserver`) with spans (`director.queue_cycle`, its phases, one `intercede.<operation>` span per CE call) and metrics (`director_*`). The two gauges, active submissions and back-off per queue, are read from the database by each tick task and reported while that reading is fresh, so several workers report the same values: aggregate them with `max`. No span attribute or metric label names a job, a pilot or a CE handle. The names are in the [OpenTelemetry reference](../../admin/reference/opentelemetry.md#director); the **DiracX Director** dashboard shows them.

## Interim choices

Some of what the director needs does not exist in DiracX yet. Each stand-in is meant to be replaced, and is kept in one place:

| Missing in DiracX               | Stand-in                                                                                                                                                 |
| ------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| CS `Resources` (sites, CEs)     | A YAML queue file (`DIRACX_DIRECTOR_QUEUES_FILE`), checked as a whole when it is loaded; a broken file stops the director, it is never half-used         |
| A matcher                       | Jobs "for a queue" are the VO's waiting jobs whose `Site` is the queue's site (or `ANY`, for pilots)                                                     |
| Optimizers                      | Submitted jobs stay `Received`; `Received` and `Waiting` both count as waiting, and a pushed job is moved through `Waiting` to `Matched` by the director |
| Pilot authentication            | Secrets are generated and shipped, and only their hash is stored; nothing checks them yet                                                                |
| A real pilot                    | The placeholder pilot                                                                                                                                    |
| Credentials from a store or IdP | `FileCredentialProvider` reads a token or SSH key file named in the queue file, at every CE call (the integration stacks renew theirs at every start)    |
| Input and output sandboxes      | A pushed job runs its executable only; its stdout (last 1024 characters) becomes the `StandardOutput` job parameter                                      |

## Testing

- `diracx-logic/tests/director/`: the engine, both sources, the queue file and the adapter, against one shared in-memory interCEde backend, with time as a parameter.
- `diracx-tasks/tests/director/test_tasks.py`: the tasks, their locks and telemetry.
- `diracx-tasks/tests/director/test_stack.py`: real CEs, interCEde's integration stacks (`htcondor`, `ssh-slurm`), marked `director_stack`; run with `DIRACX_DIRECTOR_STACKS=1`.
- `diracx-tasks/director-demo/`: everything together on one machine, and a scaling check with two workers.
