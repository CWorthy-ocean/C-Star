GPU runs default to the new bundled ``roms-marbl-gpu-0.3.1-default`` (roms-marbl-gpu 0.3.1), which writes different output from an unchanged setup; ``roms-marbl-gpu-0.2.0-default`` stays for reproducing 0.2.0 answers.

- Bulk-forced runs read air temperature and humidity at 2 m, the height in roms-tools forcing, where 0.2.0 assumed 10 m.
- The new spec turns off the vertical smoothing of the LMD mixing coefficients (``vertical_mixing.lmd_vsmooth``), which roms-marbl-gpu 0.3.1 leaves on, as earlier releases always did.
