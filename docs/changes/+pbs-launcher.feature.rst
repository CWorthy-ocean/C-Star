``cstar blueprint submit`` and ``cstar workplan submit`` now submit to PBS Pro, on NCAR's Derecho or a system whose system file says ``family: pbs``: each step is a PBS job that waits for the steps it depends on, and ``cstar run show``, ``cstar run cancel`` and ``--resume`` follow those jobs.
- This was tested on NCAR's Derecho with C-Star's bundled Derecho settings: submit, dependencies, cancel and ``--resume``, and one- and two-node ROMS runs.
- Inside a PBS job, ``cstar workplan submit`` now queues each step as a job of its own; to run the steps in that job instead, set ``compute_environment.launcher: local`` in the workplan.
- ``cstar init`` asks for the PBS project code (account), queue and walltime on a PBS system.
- On Derecho, C-Star's own job status queries bypass NCAR's caching ``qstat`` (it sets ``QSCACHE_BYPASS`` for those calls only), so you need not export it; a job that ``qstat`` does not know yet in the first minutes after submission reads as queued.
