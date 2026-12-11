The bundled ``standard`` OutputSpec is removed; use ``daily-restarts``.
Switching changes output volume: ocean averages are daily instead of weekly,
surface fluxes are one file per day instead of one per ten years, and history,
diagnostic and BGC files hold one record instead of seven. Use
``monthly-restarts`` if you want the ucla-roms default cadences (weekly
averages) without daily restarts. A blueprint that names ``standard`` still
runs through the CLI and Forge, because Forge takes the output settings stored
in the blueprint and never looks a spec up by name. The wizard loads it with
``daily-restarts`` selected and the stored values kept as overrides.
