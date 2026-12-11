The bundled ``standard`` OutputSpec is removed; use ``daily-restarts``, which
differs only in writing one record per file and in daily rather than weekly
ocean averages and yearly surface fluxes. A Forge blueprint that names
``standard`` still runs, because its output settings are stored in the
blueprint, and the wizard loads it with ``daily-restarts`` selected and the
stored values kept as overrides. Asking the catalog for ``standard`` raises an
error that names the replacement.
