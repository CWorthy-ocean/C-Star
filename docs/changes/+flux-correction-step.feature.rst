A new ``flux_correction`` application builds the barotropic flux correction that an offline run reads, from the physics the online run saved; one file serves every release scenario run on that physics.
- The ``flux-correction-from`` directive gives an offline step the file a ``flux_correction`` step wrote, and ``offline-settings-from`` lets the ``flux_correction`` step read its settings from that offline step.
- The ``flux_correction`` blueprint schema 1.0.0 is published under ``docs/schemas``.
- C-Star now depends on ``scipy``, for the correction's Poisson solve.
