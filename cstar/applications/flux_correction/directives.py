"""The ``offline-settings-from`` directive: a flux step reads its settings from the offline step it serves."""

import copy
import typing as t
from collections.abc import Mapping, Sequence
from pathlib import Path

import yaml

from cstar.applications.flux_correction.blueprint import OFFLINE_BLUEPRINT_FIELD
from cstar.applications.ucla_roms.models import APP_NAME as OFFLINE_APPLICATION
from cstar.applications.ucla_roms.transforms import FluxCorrectionDirective
from cstar.base.application_names import canonical_application
from cstar.base.exceptions import CstarError
from cstar.orchestration.models import DeferredBlueprintRef, InlineBlueprintRef, StepRef
from cstar.orchestration.orchestration import LiveStep
from cstar.orchestration.transforms import (
    ApplyOverridesDirective,
    DirectiveConfig,
    OverrideDirective,
    allowed_directives,
    lookup_step,
    resolve_deferred_blueprint,
)

if t.TYPE_CHECKING:
    from cstar.orchestration.orchestration import LiveWorkplan

OFFLINE_DIRECTIVES_NAME: t.Final[str] = "offline_directives.yaml"
"""The name, in the flux step's ``work`` directory, of the offline step's directives as applied here."""


class OfflineSettingsDirective(OverrideDirective):
    """A transform that sets the flux step's `offline_blueprint` to the final
    blueprint of the offline step it makes the correction for.

    The configuration is ``step: <offline step>`` and nothing else. The offline
    step is the one whose ``flux-correction-from`` directive names this step. The
    directive applies that step's directives, without ``flux-correction-from``, to
    its blueprint, as the step itself would at start-up, so the correction is made
    from the physics, the run window, the namelist overrides and the surface-flux
    choice written once, on the offline step. Applying the directives also runs
    each one's `verify`, so a physics file that does not cover the run stops the
    flux step before any file is built. Every blueprint written on the way goes to
    the flux step's own ``work`` directory, none to the offline step's.

    The offline step is downstream of this step, so it is not named in
    `referenced_steps`; instead `workplan_problems` checks at schedule time that
    the offline step names this step, and that every step its directives and its
    blueprint need is also an upstream dependency of this one.
    """

    KEY_STEP: t.Final[str] = "step"
    """Key naming the offline step."""

    @classmethod
    def key(cls) -> str:
        return "offline-settings-from"

    @classmethod
    def _config_problems(cls, config: Mapping[str, t.Any]) -> list[str]:
        """Return the config-shape problems of an `offline-settings-from` directive.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.

        Returns
        -------
        list[str]
        """
        extra = sorted(set(config) - {cls.KEY_STEP})
        name = config.get(cls.KEY_STEP)
        if extra or not isinstance(name, str) or not name.strip():
            return [
                f"Invalid offline settings transform configuration; supported "
                f"configuration: {cls.KEY_STEP}, which names the offline step "
                f"(a step name), provided configuration: "
                f"{', '.join(sorted(config)) or 'none'}"
            ]
        return []

    @classmethod
    def validate_directives(
        cls, config: Mapping[str, t.Any], step: LiveStep
    ) -> Sequence[str]:
        """Validate an `offline-settings-from` directive's config at schedule time.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on.

        Returns
        -------
        Sequence[str]
        """
        return cls._config_problems(config)

    @classmethod
    def workplan_problems(
        cls,
        config: Mapping[str, t.Any],
        step: LiveStep,
        steps: Sequence[LiveStep],
        ancestors: Mapping[str, set[str]],
    ) -> Sequence[str]:
        """Check the offline step against this step and the steps upstream of it.

        The offline step must run `ucla_roms` and name this step in its
        ``flux-correction-from`` directive. Every step its other directives name,
        and the step that generates its blueprint, must be an upstream dependency
        of this step: this step runs before the offline step, and without them it
        could run before the files it reads exist.

        Parameters
        ----------
        config : Mapping[str, t.Any]
            This directive's own configuration mapping.
        step : LiveStep
            The step the directive is configured on.
        steps : Sequence[LiveStep]
            Every step of the workplan.
        ancestors : Mapping[str, set[str]]
            Each step's name to its transitive `depends_on` ancestors.

        Returns
        -------
        Sequence[str]
        """
        if cls._config_problems(config):
            return []  # reported by `validate_directives`
        name = str(config[cls.KEY_STEP]).strip()
        offline = next((s for s in steps if s.name == name), None)
        if offline is None:
            return [f"the offline step {name!r} is not a step of this workplan"]
        if canonical_application(offline.application) != OFFLINE_APPLICATION:
            return [
                f"step {name!r} runs {offline.application!r}, but a flux correction "
                f"is made for a {OFFLINE_APPLICATION!r} step"
            ]
        fcf = FluxCorrectionDirective.key()
        named = offline.directives.get(fcf)
        if not isinstance(named, Mapping) or named.get("step") != step.name:
            return [
                f"step {name!r} must name this step in its `{fcf}` directive "
                f"(`{fcf}: {{step: {step.name}}}`), so that it reads the file this "
                f"step writes"
            ]
        upstream = ancestors[step.name]
        problems = []
        for needed in cls._steps_needed_by(offline):
            try:
                token = str(StepRef.parse(needed))
            except ValueError:
                continue  # reported for the offline step itself
            if token not in upstream:
                problems.append(
                    f"step {name!r} reads from step {needed!r}, which is not an "
                    f"upstream dependency of this step (via depends_on): add it to "
                    f"this step's depends_on, since this step applies {name!r}'s "
                    f"directives"
                )
        return problems

    @staticmethod
    def _steps_needed_by(offline: LiveStep) -> list[str]:
        """Name the steps whose output the offline step's blueprint and directives read.

        Parameters
        ----------
        offline : LiveStep
            The offline step.

        Returns
        -------
        list[str]
        """
        needed: list[str] = []
        if isinstance(offline.blueprint_path, DeferredBlueprintRef):
            needed.append(offline.blueprint_path.from_step)
        allowed = allowed_directives(offline.application)
        for key, config in offline.directives.items():
            directive = allowed.get(key)
            if (
                directive is None
                or key == FluxCorrectionDirective.key()
                or not isinstance(config, Mapping)
            ):
                continue
            needed.extend(directive.referenced_steps(config))
        return needed

    def _generate_overrides(self) -> dict[str, t.Any]:
        """Return no overrides yet: they need the step the directive runs on (`__call__`).

        Returns
        -------
        dict[str, t.Any]
        """
        return {}

    def __call__(self, step: LiveStep) -> Sequence[LiveStep]:
        """Set `offline_blueprint` from the offline step, then apply it to `step`.

        Parameters
        ----------
        step : LiveStep
            The flux step, whose working directory the intermediate blueprints
            are written to.

        Returns
        -------
        Sequence[LiveStep]
        """
        self._system_overrides = {
            OFFLINE_BLUEPRINT_FIELD: self._offline_blueprint(step.working_dir)
        }
        return super().__call__(step)

    def _offline_blueprint(self, working_dir: Path) -> str:
        """Build the offline step's blueprint as it would start, without the correction.

        Parameters
        ----------
        working_dir : Path
            The flux step's working directory.

        Returns
        -------
        str
            The path of the final blueprint, under `working_dir`.

        Raises
        ------
        CstarError
            If the offline step is not in the workplan, has an inline blueprint
            not yet written, or a directive of it refuses its files.
        """
        workplan = self.workplan
        name = str(self._config[self.KEY_STEP]).strip()
        try:
            offline = lookup_step(workplan, name)
        except KeyError as err:
            raise CstarError(
                f"The `{self.key()}` directive names step {name!r}, which is not in the workplan"
            ) from err

        directives: dict[str, t.Any] = copy.deepcopy(dict(offline.directives))
        directives.pop(FluxCorrectionDirective.key(), None)
        apply = directives.setdefault(
            ApplyOverridesDirective.key(),
            {
                ApplyOverridesDirective.KEY_OVERRIDES: {},
                ApplyOverridesDirective.KEY_APPLICATION: offline.application,
            },
        )
        # a blueprint written to the offline step's directory would be one it did not write itself
        overrides = apply.setdefault(ApplyOverridesDirective.KEY_OVERRIDES, {})
        overrides["working_dir"] = working_dir.as_posix()

        work_dir = working_dir / "work"
        work_dir.mkdir(parents=True, exist_ok=True)
        file = work_dir / OFFLINE_DIRECTIVES_NAME
        file.write_text(yaml.safe_dump({"directives": directives}, sort_keys=False))
        return DirectiveConfig.apply_directives(
            str(file), self._source_blueprint(offline, workplan), workplan=workplan
        )

    @staticmethod
    def _source_blueprint(offline: LiveStep, workplan: "LiveWorkplan") -> str:
        """Locate the blueprint the offline step starts from.

        Parameters
        ----------
        offline : LiveStep
            The offline step.
        workplan : LiveWorkplan
            The workplan, for a blueprint another step generates.

        Returns
        -------
        str

        Raises
        ------
        CstarError
            If the blueprint is inline, which a running workplan has written to a file.
        """
        ref = offline.blueprint_path
        if isinstance(ref, DeferredBlueprintRef):
            return str(resolve_deferred_blueprint(ref, workplan))
        if isinstance(ref, InlineBlueprintRef):
            raise CstarError(
                f"Step {offline.name!r} has an inline blueprint that was not written "
                "to a file; schedule the workplan again."
            )
        return str(ref)

    @t.override
    @staticmethod
    def suffix() -> str:
        """Return a suffix used when persisting a resource modified by this transform.

        Returns
        -------
        str
        """
        return "osfrom"


DirectiveConfig.register(OfflineSettingsDirective.key(), OfflineSettingsDirective)
