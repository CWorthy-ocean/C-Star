A Forge grid can take its bathymetry from your own CSV or netCDF file of ``lat``, ``lon`` and ``z``: set ``topography_source: custom`` and put the file in ``topography_path``, or pick **custom** as the wizard's topography source. It needs a ROMS-Tools release later than 5.5.0.
- For a custom source, the wizard's **Refresh preview** shows your data beside the grid's bathymetry.
- **Refresh preview** warns where the data leaves part of the grid's water uncovered, and shows no plot when the grid cannot be built.
