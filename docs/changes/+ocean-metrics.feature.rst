A new, experimental ``ocean_metrics`` application runs an ocean-metrics check suite as a workplan step and keeps the report in the step; it may change in any release without notice.
- A blueprint names a template (``suite: mid-run-check`` or ``input-check``) with the files it reads, or a suite file of one's own (``suite_file``).
- With ``gate: true``, a ``stop`` verdict fails the step and cancels the steps that depend on it; this needs an ocean-metrics release that reports verdicts.
- ocean-metrics is optional: ``pip install ocean-metrics``, or C-Star's ``ocean-metrics`` extra. Without it, ``cstar workplan check`` refuses a workplan that uses the application.
