.. _transformations-index:

Data transformations
====================

Two small applications sit between model runs in a nested experiment. Each
takes files that one UCLA-ROMS run wrote and turns them into an input for
another, so that a workplan can carry a simulation from a coarse grid to a
fine one and back without any hand-editing in between. A third, ``flux_correction``,
makes the correction file an offline run reads.

.. toctree::
   :maxdepth: 1

   Creating initial conditions for a nest <nest_ic>
   Upscaling CDR tracers <upscaler>
   Flux correction for offline runs <flux_correction>

These three have blueprints of only a few fields, mostly paths into other
steps' directories, so in a workplan they are written inline: the step says
``blueprint: inline`` and gives the fields under ``blueprint_overrides``,
using placeholders such as ``{{output_dir: parent}}`` to reach the other
steps' files. See :doc:`../../workplans/index` for inline blueprints and
:doc:`../../workplans/references` for the placeholders. A ``flux_correction``
step needs none of this: its directive fills the blueprint in.

The :doc:`nesting and upscaling tutorial <../../tutorials/nesting_upscaling>`
runs the first two applications in one workplan on a laptop-sized pair of grids.
