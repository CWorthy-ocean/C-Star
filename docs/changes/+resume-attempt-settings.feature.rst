A resumed run can change its walltime, queue and account.
- Change ``CSTAR_SCHEDULER_MAX_WALLTIME``, ``CSTAR_SCHEDULER_QUEUE``, ``CSTAR_SCHEDULER_ACCOUNT`` or their ``GPU`` forms in your shell or configuration file; a warning names each that differs from the run's record.
- ``cstar workplan submit <workplan> --resume`` accepts a workplan whose only edits are a ``max_walltime``, ``queue_name`` or ``account_name``, and later re-entries of the run keep them.
