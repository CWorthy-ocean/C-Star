The default ModelSpec, the wizard default, the bundled domains and the integration pin move to ``roms-marbl-0.18-default`` (ucla-roms 0.18.0), which writes different output from an unchanged setup; ``roms-marbl-0.17-default`` stays for reproducing 0.17.1 answers.

- Bulk-forced runs read air temperature and humidity at 2 m, the height in roms-tools forcing, where 0.17.1 took them as 10 m and so weakened the turbulent heat loss (ucla-roms #570).
- The new spec turns off the vertical smoothing of the LMD mixing coefficients (``vertical_mixing.lmd_vsmooth``), which ucla-roms 0.18.0 leaves on, as earlier releases always did (ucla-roms #571).
- Averaged CDR-LiTE files change in about their seventh significant digit, from double-precision averaging weights (ucla-roms #565).
