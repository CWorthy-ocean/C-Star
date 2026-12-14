An ``outputs-from`` directive names the segments an experimental ``ocean_metrics`` check reads, so a workplan no longer spells their output paths or the Forge grid's file name.
- ``outputs-from: {steps: [segment-02]}`` fills ``outputs`` with each named step's output, in order, and ``grid`` with the grid the first one ran on, when the check starts.
- It works with ``suite: mid-run-check`` and with a ``suite_file``, such as a final report over every segment.
- The ``ocean_metrics_checks.yaml`` workplan template uses it, and a new page, "Checking a run with ocean-metrics", shows example workplans.
