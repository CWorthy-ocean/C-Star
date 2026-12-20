.. _flux-correction:

Flux correction for offline runs
================================

An offline run of UCLA-ROMS (the ucla-roms offline branch) does not compute the
physics. It reads the velocities, free surface and mixing that an earlier
online run saved, and advects tracers with them. That saves a great deal of
compute when you want many tracer experiments, such as several carbon dioxide
removal (CDR) releases, on one physical state. Read back as they were saved,
though, the fluxes do not close the free surface exactly, and the offline free
surface would drift away from the online one over days. The ``flux_correction``
application removes that mismatch: it reads the saved physics once and writes a
correction file that the offline run reads, so that the offline run carries the
same free surface as the online one.

The correction depends only on the saved physics and the offline settings, not
on the tracers. One file serves every offline run on that physics with the same
time step, flux source, open sides and river; C-Star refuses it for a run that
differs in any of them.

Using it in a workplan
----------------------

Three steps do the work: the online run that saves the physics, a
``flux_correction`` step, and the offline run that reads the correction. The
example leaves out the online run's own blueprint and outputs. Its online step
needs ``wrt_swflx`` in its surface-flux output settings, its history saved at
the offline time step, and a restart every hour. The offline run starts from the
first restart after the first saved surface-flux record, and stops one output
period before the online run does, because the last step of an offline run reads
the physics record after its end.

.. code-block:: yaml

   steps:
     - name: forge
       application: forge
       blueprint: ./forge.yaml

     - name: online
       application: ucla_roms
       blueprint:
         from_step: forge
       depends_on:
         - forge

     - name: flux
       application: flux_correction
       blueprint: inline
       depends_on:
         - forge
         - online
       directives:
         offline-settings-from:
           step: offline

     - name: offline
       application: ucla_roms
       blueprint:
         from_step: forge
       depends_on:
         - forge
         - online
         - flux
       blueprint_overrides:
         namelist_overrides:
           offline_settings:
             offline: true
             offline_zeta_mode: carry
             offline_bulk_frc: false
             offline_read_swflx: true
         runtime_params:
           end_date: "2012-01-01 02:59:00"
       directives:
         continue-from:
           step: online
           timestamp: "2012-01-01 01:00:00"
         offline-physics-from:
           step: online
           swflx: history
         flux-correction-from:
           step: flux

Submit it as any workplan (see :doc:`../../workplans/index`). The ``flux`` step
runs when ``online`` has finished and before ``offline`` starts. Two directives
connect the steps: ``offline-settings-from`` on the flux step names the offline
step and takes the time step, saved physics, open boundaries, surface flux
choice, river file and run window from it, so you write them once;
``flux-correction-from`` on the offline step hands it the file the flux step
wrote. Both are described in :doc:`../../workplans/directives`.

The blueprint
-------------

In a workplan the step is written inline and the directive fills in the
blueprint, so there is nothing to add. The fields are:

``offline_blueprint``
   The offline run's final ``ucla_roms`` blueprint, without a correction.
   ``offline-settings-from`` sets it. Outside a workplan, give the path.
``check`` (optional, default ``true``)
   Replay the offline driver's free-surface steps with the written file, and
   fail the step if the carried free surface differs from the saved one by more
   than the tolerance in the field's description in the blueprint schema.

What it leaves behind
---------------------

The step's ``output`` directory holds:

``flux_correction.nc``
   The correction file the offline run reads.
``flux_correction.json``
   The settings the correction was made for and its statistics, including the
   result of the check.
