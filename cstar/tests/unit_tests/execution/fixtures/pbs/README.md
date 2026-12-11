# PBS command output (best guesses, not captured)

The files here stand in for the output of PBS Pro commands on NCAR's Derecho.
None of them came from a PBS machine: they were written from PBS Pro's
documentation and the OpenPBS source (`src/include/job.h`,
`src/cmds/qstat.c`, `src/server/req_delete.c`, `src/server/svr_jobfunc.c`,
`src/resmom/mom_main.c`). `jobs.json` says so with `"captured": false`.

The tests read every job id through `jobs.json`, so captured output can
replace a file as it is: drop it in under the same name, put its job ids in
`jobs.json`, and set `"captured": true`. A test that then fails shows where the
guess in `pbs_status_map` (`cstar/execution/scheduler_job.py`) was wrong.

| File | Stands in for |
|---|---|
| `qsub.txt` | stdout of `qsub job.sh` |
| `qstat_live.json` | `qstat -x -f -F json <ids>` while the jobs are live: one queued, one held on an `afterok` dependency, one running |
| `qstat_finished.json` | `qstat -x -f -F json <ids>` once they have ended: exit 0, exit 3, `qdel` while running (`sleep 600`), `qdel` while held (`qsub -h`), a walltime kill (`walltime=00:01:00`, sleeps 300), and a job whose `afterok` dependency (the exit-3 job) failed |
| `qstat_finished.txt` | `qstat -x -f <ids>` (plain output) of the same finished jobs, read when the JSON cannot be parsed |
| `qstat_forgotten.stderr` | stderr of `qstat -x -f -F json 1`, an id the server does not know (exit code in `jobs.json`) |
| `qstat_server_down.stderr` | stderr of `qstat` when the server cannot be reached (exit code in `jobs.json`) |

The guesses to check against a capture:

- A `qdel` sets `substate` 91 whether the job was running or queued.
- A walltime kill sets `Exit_status` -29.
- A job the server removes because its `afterok` dependency failed has no
  `Exit_status`.
- An unknown id prints `qstat: Unknown Job Id <id>` on stderr and exits 153,
  and the JSON still lists the ids the server knows.
- `qsub` prints only the job id.
