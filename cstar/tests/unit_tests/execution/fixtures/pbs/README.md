# PBS command output (captured on Derecho)

The files here are output of PBS Pro commands on NCAR's Derecho, captured on
2026-12-14 and 2026-12-17 (PBS 2024.1.6; the server keeps finished jobs for
`job_history_duration` = 72:00:00, which is why `qstat -x` still reports them).
Records are kept whole apart from anonymization (the user name is `user`, the
project code `UABC0001`, the e-mail address `user@example.org`) and
`Variable_List`, which is dropped from every record: all C-Star jobs are `-V`
jobs, and PBS's JSON stayed valid with their exported shell functions.

Three files are not verbatim captures, and `jobs.json` marks them
`"captured": false`:

- `qstat_server_down.stderr` was written by hand.
- `qstat_cache_mixed.stdout` was written from NCAR's qstat-cache source.
- `qstat_forgotten.stderr` restates a captured line on stderr: Derecho's caching
  wrapper printed it on stdout.

The tests read every job id through `jobs.json`. A test that fails after a file
is replaced shows where `pbs_status_map` (`cstar/execution/scheduler_job.py`)
is wrong.

| File | Holds |
|---|---|
| `qsub.txt` | stdout of `qsub job.sh` |
| `qstat_live.json` | `qstat -x -f -F json <ids>` while the jobs are live: one queued, one held on an `afterok` dependency, one running (2026-12-17): two live snapshots joined under one header, jobs 8577210 and 8577211 from one run and the queued job 8577279 from another run about 265 s later |
| `qstat_finished.json` | the same once they have ended: exit 0, exit 3, `qdel` while running (`sleep 600`), `qdel` while held (`qsub -h`), a walltime kill (`walltime=00:01:00`, sleeps 300), and a job whose `afterok` dependency (the exit-3 job) failed. Captured on 2026-12-14 through NCAR's caching `qstat`, which prints numbers (`substate`, `Exit_status`) as strings; the other captures, made with it bypassed, have integers. C-Star reads both |
| `qstat_finished.txt` | `qstat -x -f <ids>` (plain output) of the six finished jobs, read when the JSON cannot be parsed. Long lines are joined, not wrapped as PBS wraps them at 80 columns |
| `qstat_forgotten.stderr` | the message for an id the server does not know, `qstat -x -f -F json 1.desched1` (exit code in `jobs.json`) |
| `qstat_server_down.stderr` | stderr of `qstat` when the server cannot be reached (exit code in `jobs.json`) |
| `qstat_cache_just_submitted.stdout` | stdout of NCAR's caching `qstat -x -f -F json <11 ids>` moments after `qsub`. Each id is `Unknown Job Id`, the first glued to the JSON header; exit 153, empty stderr |
| `qstat_cache_deleted_held.stdout` | the same wrapper for a held job just deleted with `qdel` |
| `qstat_cache_mixed.stdout` | what the wrapper prints for two unknown ids around a known one (from `print_job` in `src/qscache/qscache.py`) |

What the captures showed:

- A `qdel` sets `substate` 91 whether the job was running or queued. A job
  killed while running has `Exit_status` 271 (256 + SIGTERM); one deleted while
  held has none. A `qdel` that lands as the script exits 0 leaves substate 91
  with `Exit_status` 0 (2026-12-17, job 8577274), which C-Star reads as
  completed.
- A walltime kill sets `Exit_status` -29 (substate 93).
- A job whose `afterok` dependency failed is not removed: it stays in the
  history as `F`, substate 92, with no `Exit_status` (and no `stime`).
- An unknown id gives `qstat: Unknown Job Id <id>` and exit 153. On Derecho the
  caching wrapper put that line on stdout, inside the JSON, with empty stderr;
  C-Star reads both places. `qstat_forgotten.stderr` holds the line as the
  plain `qstat` writes it on stderr, which was not captured.
- `qsub` prints only the job id.
- Right after `qsub`, the caching `qstat` does not know a job yet (see
  `qstat_cache_just_submitted.stdout`).
- `job_state` letters seen: Q, H (substate 22, `Hold_Types` s), R (41, 42),
  E (53) and F (91, 92, 93).

On Derecho `qstat` on `PATH` is NCAR's caching wrapper (qstat-cache), not PBS's
own. C-Star sets `QSCACHE_BYPASS` for its `qstat` calls so the wrapper calls the
real one; the `qstat_cache_*` files are what the wrapper prints without it. The
pre-commit whitespace hooks removed the trailing spaces of the captured header
lines.
