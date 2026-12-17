While SLURM's accounting lags behind new jobs, ``cstar run show`` no longer reports queued steps as unsubmitted, and resuming a workplan no longer submits a step a second time.
- C-Star now asks ``squeue`` about the jobs the scheduler still holds and ``sacct`` about the rest; on Anvil, ``sacct`` was seen running 16 to 19 minutes behind.
- A completed dependency that ``sacct`` does not list yet no longer makes the next step's submission fail.
- ``SlurmJob.status`` in the Python API asks ``squeue`` first in the same way.
