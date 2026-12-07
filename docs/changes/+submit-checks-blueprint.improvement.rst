``cstar blueprint submit``, ``cstar workplan submit`` and ``cstar workplan check`` now refuse a step whose blueprint ``cstar blueprint check`` rejects, before any job is queued.
- With ``partitioning.use_pio: true``, ``cstar blueprint check`` and these commands report a missing ``NETCDFHOME`` or ``PNETCDFHOME``.
- A Forge step's settings problems now stop submission instead of failing inside its job.
- A step whose blueprint an upstream step writes is still checked only when it runs.
