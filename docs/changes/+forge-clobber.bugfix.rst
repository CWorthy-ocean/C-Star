``--clobber`` now empties a Forge step (its generated inputs, blueprints, build configuration and ``output/``) from ``cstar workplan``, ``cstar blueprint`` and ``cstar forge run``; workplan and blueprint runs ignored it.
- ``logs/`` and the shared source-data cache are kept.
- ``cstar forge run --clobber`` is refused with ``--only-inputs``, ``--no-generate`` or ``--no-configure``, which would not recreate what it deletes.
- The warning at submission counts the Forge inputs a clobbered step will delete.
