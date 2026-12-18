A chain of workplan steps can be submitted to SLURM as one throttled job array with ``chain_submission: array``, so its waiting segments gain queue age and start sooner on clusters whose priority is mostly age, such as Anvil.
- Set it in ``compute_environment.scheduler`` or a step's ``compute_overrides.scheduler``; the ``chunk_steps`` and ``spinup_ramp`` patterns take ``chain_submission="array"``.
- A segment stops the chain when the one before it failed, and after a node failure the chain continues in order; ``cstar workplan submit --resume`` submits the unfinished segments as a new array.
- ``cstar workplan check`` refuses the setting outside SLURM, on a chain whose segments depend on more than the one before, and on a chain longer than the queue's per-user submit limit.
- Each segment keeps its own walltime; the array is submitted with the longest, and each shorter segment's limit is lowered after submission.
