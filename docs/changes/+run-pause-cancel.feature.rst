New ``cstar run pause <run-id>`` and ``cstar run cancel <run-id>`` stop a workplan run partway, for example to move the rest of it to a new C-Star or ucla-roms release.
- ``pause`` cancels the queued steps and lets running steps finish; submitting the workplan again continues the run.
- ``cancel`` also stops running steps, asking first unless ``--yes``; a stopped step starts over when resubmitted, or continues from its last restart with ``--resume``.
- Both take ``--dry-run``, and exit 1 when a step cannot be cancelled from this machine.
