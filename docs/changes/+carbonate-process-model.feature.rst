A new, experimental ``carbonate_process_model`` application runs carbonate-process-model's box or water column from the model's own blueprint and writes NetCDF; it may change without notice.
- ``code`` pins a model commit by its full hash; C-Star fetches that commit's ``src`` directory into its cache the first time it is checked or run.
- ``cstar blueprint check`` and ``cstar workplan check`` ask the model to check the blueprint, so a mistake is refused before a job is queued.
- ``baseline: true`` also runs the blueprint with its doses removed, into ``output/<name>.baseline.nc``.
