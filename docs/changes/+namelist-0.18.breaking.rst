New namelist tier for ucla-roms >= 0.18.0: it adds ``&TRACER_ADVECTION_SETTINGS``, ``marbl_tendency_limit``, ``bulk_tair_height``, ``bulk_qair_height`` and ``lmd_vsmooth``. Earlier releases stop on unknown namelist keys, so they keep the 0.17 tier, and Forge rejects the new settings there with an error naming 0.18.0.

- A run pinned to a ucla-roms branch, or to a commit hash C-Star cannot resolve, gets the newest tier, so code without ucla-roms #568-#571 stops on the new keys; pin the ``0.18.0`` tag or code that has them. A GPU run pinned to a roms-marbl-gpu branch likewise gets the 0.3.1 namelist.
- From 0.18.0 Forge refuses ``cppdefs.parabolic_splines: true``: choose ``spline`` as each block's vertical scheme (``tracer_advection``) instead.
