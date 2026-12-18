The ``upscaler`` step failed ("need at least one array to concatenate") on a child run without MARBL (ucla-roms 0.17 and later, CDR-LiTE tracers only); it now writes the child's CDR-LiTE fluxes, named in ``cdr_trc_name``.
- ALK and DIC columns appear only when the child's ``_uscl`` files hold them.
- ``_uscl`` files with no open boundary or no tracer flux stop the step with a message saying so.
