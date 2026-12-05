``cstar admin clean --run-id`` could delete the whole data home, or another output root an older release recorded as a run's directory; it now leaves that directory alone and removes only the run's record.
- ``cstar run check --repair`` rewrote links across such a root and ``cstar run gather`` replaced its ``gathered_output``; both now refuse.
- ``cstar run show``, ``check``, ``path``, ``promote`` and ``compress`` refuse such a run too, and say where its files are.
