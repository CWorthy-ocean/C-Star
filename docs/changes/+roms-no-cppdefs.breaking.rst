New namelist tier for ucla-roms >= 0.17.0, the first release without ``cppdefs.opt``: every former CPP key is a namelist setting and ``ub_tune`` is renamed ``apply_sponge_tune``; earlier releases keep the 0.16 tier and their ``cppdefs.opt``.
- Branch pins select the newest tier, so a run pinned to a ucla-roms branch without ucla-roms #521 gets no ``cppdefs.opt`` and its build fails.
- A commit-hash pin resolves to its nearest release tag, so until 0.17.0 is tagged a hash past ucla-roms #521 still gets a ``cppdefs.opt``, which that ROMS refuses; pin the branch instead.
- A ``ucla_roms`` blueprint for 0.17.0 or later that sets ``ub_tune`` in ``namelist_overrides`` is refused; set ``apply_sponge_tune``.
