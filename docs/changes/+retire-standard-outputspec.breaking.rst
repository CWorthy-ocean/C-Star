The bundled ``standard`` OutputSpec is removed; use ``daily-restarts``. It
differs only in averaging ocean fields and surface fluxes daily (``standard``
averaged ocean fields weekly and surface fluxes yearly) and in packing output
files so they roll over at least daily. A Forge blueprint that names
``standard`` still runs, because its output settings are stored in the
blueprint, and the wizard loads it with ``daily-restarts`` selected and the
stored values kept as overrides. Asking the catalog for ``standard`` raises an
error that names the replacement.
