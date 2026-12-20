"""The ``flux_correction`` application: the barotropic flux correction of an offline run.

`tool` holds the library that builds the correction file the offline driver
reads with ``offline_flux_cor``, `blueprint` and `run` make it a workplan step,
`directives` holds the directive that gives the step its settings from the
offline step, and `app` registers the application. The offline step reads the
file with the ``flux-correction-from`` directive of ``ucla_roms``.
"""

from cstar.applications.flux_correction import app as app
