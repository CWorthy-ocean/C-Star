Forge models pinned to ucla-roms 0.18.0 or later have settings for the tracer advection schemes (``tracer_advection``), the vertical smoothing of LMD mixing (``vertical_mixing.lmd_vsmooth``) and MARBL's tendency filter (``marbl_bgc.marbl_tendency_limit``), also in the wizard's advanced settings.

- Forge refuses, before generating inputs, a combination ROMS stops on, such as ``mpdata`` or the positivity limiter with CDR-LiTE tracers.
- Parabolic splines are each block's ``spline`` vertical scheme; the wizard shows ``cppdefs.parabolic_splines`` only for earlier releases, or while a loaded blueprint has it on.
