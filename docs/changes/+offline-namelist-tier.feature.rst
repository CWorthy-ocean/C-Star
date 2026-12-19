C-Star validates the ``&OFFLINE_SETTINGS`` group of the ucla-roms offline branch when ucla-roms is pinned by a branch name or a non-release tag.
- ``offline_settings.offline_read_swflx`` reads the saved rain minus evaporation (``swflx``) from the offline physics; C-Star requires the variable in the files when it is set.
- A build with such a pin records the new schema name, which an earlier C-Star cannot read back; a branch build made before this change refuses the group until it is rebuilt.
