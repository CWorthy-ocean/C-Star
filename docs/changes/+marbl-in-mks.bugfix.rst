Forge's ``marbl_in`` held MARBL's settings in cgs units, but ROMS runs MARBL in MKS, so particle remineralization lengths were 100 times too long and iron scavenging rates 100 times too small; every bundled model spec now uses the MKS file.
- A Forge blueprint written by an earlier C-Star keeps the cgs file; build it again in the wizard to take the fix.
- ucla-roms 0.18.0 and later stop at start-up on a cgs ``marbl_in``, including one you supply yourself; generate yours with MARBL's ``MARBL_generate_settings_file.py -u mks``.
