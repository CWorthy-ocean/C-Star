A second ``cstar run compress`` over a run whose files were already compressed replaced ``compress-report.yaml`` with an empty report; it now leaves the report as it was.

- A later pass that compresses more files adds them to the report, so it lists the files of every pass.
