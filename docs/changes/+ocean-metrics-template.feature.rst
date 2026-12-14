A new workplan template, ``ocean_metrics_checks.yaml``, runs Forge and a simulation in segments, checks each segment with ocean-metrics, and ends with a report on the whole run.
- It shows an advisory check, which the run does not wait for, and a check in series, which the next segment waits for.
- An ``ocean_metrics`` step with a ``suite_file`` also takes ``outputs`` and ``grid``, which fill the suite's one ``refresh:`` source with the segments' restarts.
