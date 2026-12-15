On NCAR's Derecho, ``cstar workplan submit`` no longer fails right after the first step is queued, because NCAR's cached ``qstat`` had not seen the new job yet.
- C-Star's own job status queries now bypass the cache (it sets ``QSCACHE_BYPASS`` for those calls only), so you no longer need to export it.
- A job that ``qstat`` does not know yet in the first minutes after submission is reported as queued instead of failing the run.
