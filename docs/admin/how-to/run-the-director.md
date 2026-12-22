# Run the director

The director sends pilots and push jobs to computing elements (CEs) through [interCEde](https://github.com/DIRACGrid/interCEde), follows them and removes them from the CE once finished. This guide sets it up, checks that it works, and tells what to look at when it does not. How it works is explained in [The director](../../dev/explanations/director.md).

!!! warning "Interim"

    Until the `Resources` section of the CS is modelled, the director's queues are listed in a YAML file, and its pilot is a placeholder that does not run jobs. Push mode runs a job's executable and arguments, without sandboxes.

## Prerequisites

- The `DirectorSubmissionsDB` database, like any other DiracX SQL database (`DIRACX_DB_URL_DIRECTORSUBMISSIONSDB`).
- interCEde installed with DiracX, and the CE command-line tools its backends need where the workers run (for HTCondor-CE, `condor_submit` and `condor_q`, from `htcondor-utils`).
- From where the workers run: network access to every CE, and its credential.

!!! note "Without the director"

    The `director` API service is enabled by default, like every service, and needs `DirectorSubmissionsDB`. An installation without that database sets `DIRACX_SERVICE_DIRECTOR_ENABLED=false`.

## 1. Write the queue file

One entry per queue the director serves. A queue is one place at one CE, served for one VO, in one or both modes:

```yaml
groups:                         # director groups: logical sets of sites
  campus:
    description: Sites running an HTCondor-CE
    sites: [LCG.Example.nl]     # optional: the queues of the group must be at these sites

queues:
  - name: example-htcondor      # unique; used in locks, metrics and the database
    site: LCG.Example.nl        # the DIRAC site
    group: campus
    vo: lhcb
    modes: [pilot, push]
    limits:
      max_total: 50             # copies not finished yet
      max_waiting: 10           # copies not running yet
      max_per_cycle: 5          # copies sent per cycle
    resources: {wall_time_s: 86400, cpus: 1, memory_mb: 2000}
    backend:                    # exactly what interCEde's registry.get_backend takes
      kind: htcondor-ce
      endpoint: "ce.example.nl:9619"
    credential:
      type: token               # token, ssh-key, api-key or none
      path: credentials/example-htcondor   # relative to this file
    pilot_bundle: placeholder

pilot_bundles:                  # what pilot mode sends
  placeholder:
    script: builtin:placeholder
    environment: {PILOT_SLEEP: "20", PILOT_OFFLINE: "1"}
```

- `modes`: `pilot` sends pilots while jobs of the VO wait for the queue's site or for `ANY`; `push` sends the jobs that name the queue's site themselves.
- `credential.path` names where the credential is, never the credential: a token file (or a folder holding `token`), a folder holding `id_ed25519` and `known_hosts` for SSH, or `key` and `secret` for a cloud. It is read at every CE call, so a credential renewed on disk is used without a restart.
- `dry_run: true` on a queue computes and logs what would be sent, and sends nothing.

`diracx-tasks/director-queues.example.yaml` is a complete example, for interCEde's integration stacks.

The whole file is checked when it is read, including each `backend` section against interCEde: a file with an error is not used at all, and the director logs every problem with the queue it is in, never a value from the file.

## 2. Enable it

| Variable                                | Default | Use                                                                  |
| --------------------------------------- | ------- | -------------------------------------------------------------------- |
| `DIRACX_DIRECTOR_ENABLED`               | `false` | Schedule the director's periodic task                                |
| `DIRACX_DIRECTOR_QUEUES_FILE`           |         | The queue file                                                       |
| `DIRACX_DIRECTOR_INTERVAL_SECONDS`      | `60`    | How often each queue has a cycle                                     |
| `DIRACX_DIRECTOR_UNKNOWN_GRACE_SECONDS` | `3600`  | How long a copy may be unknown to its CE before it counts as aborted |
| `DIRACX_DIRECTOR_FAILED_QUEUE_CYCLES`   | `3`     | How many cycles a queue is skipped after its CE failed               |
| `DIRACX_DIRECTOR_DRY_RUN`               | `false` | Send nothing, for every queue                                        |
| `DIRACX_DIRECTOR_DIRACX_URL`            |         | The DiracX URL given to pilots                                       |

All are listed in the [environment variables reference](../reference/env-variables.md#diracx_director_enabled). Set them for the scheduler and every worker (the file must be readable by the workers). With several workers, every queue is still handled by one cycle at a time.

## 3. Check that it works

```bash
dirac director queues          # each queue, its limits, back-off and counts per status
dirac director submissions     # each pilot and pushed job, its CE handle and status
dirac director summary         # counts per queue, kind and status
dirac pilots search            # the pilots as PilotAgentsDB records them
```

After a cycle or two with work waiting, pilots appear `Submitted`, then `Running` and `Done`, and pushed jobs go `Matched` (*Submitted to CE*), `Running` and `Done`. Finished copies are purged at the CE: `dirac director submissions --condition "Purged eq False"` should list only copies that are not finished.

## 4. Watch it

The **DiracX Director** Grafana dashboard ([Use the Grafana dashboards](monitoring/use-the-dashboards.md#diracx-director)) shows the submissions, refusals and active copies per queue, the cycle duration, the CE calls and their failures, and the lifecycle (status changes, aborts, purges). The metrics are listed in the [OpenTelemetry reference](../reference/opentelemetry.md#director_1).

## When something is wrong

| What you see                                                | What it means, what to do                                                                                                                                                       |
| ----------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Nothing is sent, the log says the queue file cannot be used | The file has an error; the log lists each one. Fix it: the next cycle reads it again                                                                                            |
| A queue is *backed off* (`dirac director queues`)           | A whole CE call failed (unreachable, credential missing or refused). `last_error` says which; the queue is retried by itself after `DIRACX_DIRECTOR_FAILED_QUEUE_CYCLES` cycles |
| Copies *refused*                                            | The CE refused some copies of a submission; the others went. The reason is in the submission's `Reason`                                                                         |
| Copies `Unknown`                                            | The CE does not know them (yet). After `DIRACX_DIRECTOR_UNKNOWN_GRACE_SECONDS` they are `Aborted`; a pushed job is then rescheduled                                             |
| A pushed job ends *Done at CE, output not retrieved*        | It finished, but its output could not be collected; the reason follows                                                                                                          |
| Pushed jobs stay `Received`                                 | Only jobs whose `Site` is a push queue's site are pushed; a job for `ANY` waits for a pilot                                                                                     |
| Copies left at a CE                                         | The director purges every finished copy once. One it could not purge is logged with its CE handle, to remove by hand                                                            |
