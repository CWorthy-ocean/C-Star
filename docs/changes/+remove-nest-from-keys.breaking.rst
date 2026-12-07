Removed: the ``nest-from`` keys ``bry_path`` and ``rst_path``; use ``path``, and a ``continue-from`` directive with the same ``path`` for the restart.
- ``cstar workplan check`` and ``cstar workplan submit`` refuse a workplan that still uses either key, naming the replacement.
- The workplan builder in the wizard rewrites both keys when it loads such a workplan.
