A new ``flux_correction`` application builds the barotropic flux correction that an offline run reads, from the physics the online run saved.
- The ``flux-correction-from`` directive gives an offline step the file a ``flux_correction`` step wrote, and ``offline-settings-from`` lets the ``flux_correction`` step read its settings from that offline step.
- One file serves every offline run on that physics with the same time step, flux source, open sides and river; C-Star refuses it for a run that differs in any of them.
- C-Star now depends on ``scipy``, for the correction's Poisson solve.
