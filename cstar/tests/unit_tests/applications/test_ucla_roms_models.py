import warnings
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from unittest import mock

import pytest
import yaml
from pydantic import ValidationError

import cstar
from cstar.applications.core import get_application
from cstar.applications.ucla_roms.adapter import (
    AddtlCodeAdapter,
    BoundaryForcingAdapter,
    CarbonateSensitivityAdapter,
    GridAdapter,
    InitialConditionAdapter,
    OfflineFluxCorrectionAdapter,
    OfflinePhysicsAdapter,
    PIOAdapter,
)
from cstar.applications.ucla_roms.models import (
    APP_NAME,
    ForcingConfiguration,
    PartitioningParameterSet,
    RuntimeParameterSet,
    UclaRomsBlueprint,
)
from cstar.orchestration.models import (
    BlueprintIdentity,
    CatalogSpecRef,
    Dataset,
    Provenance,
)
from cstar.orchestration.serialization import model_to_yaml
from cstar.pio.external_codebase import PIOExternalCodeBase


@pytest.fixture
def complete_blueprint_dict(complete_blueprint_path: Path) -> dict[str, Any]:
    """A dictionary representation of the complete example blueprint."""
    with complete_blueprint_path.open() as fp:
        return yaml.safe_load(fp)


class TestUsePIOSchema:
    """Tests for the `use_pio` model parameter and `code.pio` blueprint section."""

    def test_use_pio_defaults_false(self, complete_blueprint_dict):
        """Test that `partitioning.use_pio` defaults to False when absent."""
        complete_blueprint_dict["partitioning"].pop("use_pio", None)
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.partitioning.use_pio is False
        assert bp.code.pio is None

    def test_code_pio_requires_use_pio(self, complete_blueprint_dict):
        """Test that supplying `code.pio` without `use_pio: true` raises."""
        complete_blueprint_dict["code"]["pio"] = {
            "location": "https://github.com/NCAR/ParallelIO.git",
            "branch": "pio2_7_0",
        }
        complete_blueprint_dict["partitioning"]["use_pio"] = False
        with pytest.raises(
            ValidationError,
            match="PIO is not enabled in the partitioning configuration",
        ):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_code_pio_with_use_pio_validates(self, complete_blueprint_dict):
        """Test that `code.pio` together with `use_pio: true` validates."""
        complete_blueprint_dict["code"]["pio"] = {
            "location": "https://github.com/NCAR/ParallelIO.git",
            "branch": "pio2_7_0",
        }
        complete_blueprint_dict["partitioning"]["use_pio"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.partitioning.use_pio is True
        assert bp.code.pio is not None
        assert bp.code.pio.checkout_target == "pio2_7_0"

    def test_use_pio_without_code_pio_validates(self, complete_blueprint_dict):
        """Test that `use_pio: true` is valid without a `code.pio` section (the
        default ParallelIO source is used).
        """
        complete_blueprint_dict["partitioning"]["use_pio"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.partitioning.use_pio is True
        assert bp.code.pio is None


class TestPIOAdapter:
    """Tests for the `PIOAdapter` converting blueprint models to
    `PIOExternalCodeBase` instances.
    """

    def test_adapt_defaults_when_code_pio_absent(
        self, complete_blueprint_dict, mocksourcedata_remote_repo
    ):
        """Test that `adapt` returns a default `PIOExternalCodeBase` when the
        blueprint has no `code.pio` section.
        """
        complete_blueprint_dict["partitioning"]["use_pio"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        source_data = mocksourcedata_remote_repo(
            location="https://github.com/NCAR/ParallelIO.git", identifier="pio2_7_0"
        )
        with mock.patch(
            "cstar.base.external_codebase.SourceData", return_value=source_data
        ) as mock_source:
            pio_codebase = PIOAdapter(bp).adapt()

        assert isinstance(pio_codebase, PIOExternalCodeBase)
        mock_source.assert_called_once_with(
            location="https://github.com/NCAR/ParallelIO.git",
            identifier="pio2_7_0",
        )

    def test_adapt_honors_code_pio(
        self, complete_blueprint_dict, mocksourcedata_remote_repo
    ):
        """Test that `adapt` uses the location and checkout target from `code.pio`
        when supplied.
        """
        complete_blueprint_dict["code"]["pio"] = {
            "location": "https://github.com/my-fork/ParallelIO.git",
            "commit": "abc1234",
        }
        complete_blueprint_dict["partitioning"]["use_pio"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        source_data = mocksourcedata_remote_repo(
            location="https://github.com/my-fork/ParallelIO.git",
            identifier="abc1234",
        )
        with mock.patch(
            "cstar.base.external_codebase.SourceData", return_value=source_data
        ) as mock_source:
            pio_codebase = PIOAdapter(bp).adapt()

        assert isinstance(pio_codebase, PIOExternalCodeBase)
        mock_source.assert_called_once_with(
            location="https://github.com/my-fork/ParallelIO.git",
            identifier="abc1234",
        )


class TestNamelistOverrides:
    """Tests for the `namelist_overrides` field on `UclaRomsBlueprint`."""

    def test_defaults_to_empty_dict(self, complete_blueprint_dict):
        """Test that `namelist_overrides` defaults to `{}` when absent."""
        complete_blueprint_dict.pop("namelist_overrides", None)
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.namelist_overrides == {}

    def test_accepts_nested_partial_mapping(self, complete_blueprint_dict):
        """Test that a nested, partial mapping of namelist groups validates."""
        complete_blueprint_dict["namelist_overrides"] = {
            "time_stepping": {"dt": 30},
            "param_settings": {"np_xi": 3},
        }
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.namelist_overrides == {
            "time_stepping": {"dt": 30},
            "param_settings": {"np_xi": 3},
        }

    def test_model_params_raises(self, complete_blueprint_dict):
        """Test that the removed `model_params` field is rejected as extra."""
        complete_blueprint_dict["model_params"] = {"time_step": 60}
        with pytest.raises(ValidationError, match="model_params"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_unknown_names_rejected_for_pinned_release(self, complete_blueprint_dict):
        """Test that unknown groups/keys are an error when `code.roms` pins a
        release version, with all violations in one message.
        """
        complete_blueprint_dict["code"]["roms"]["branch"] = "v0.5.0"
        complete_blueprint_dict["namelist_overrides"] = {
            "not_a_group": {"dt": 1},
            "time_stepping": {"not_a_key": 1},
        }
        with pytest.raises(ValidationError, match="not_a_group.*not_a_key"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_version_specific_key_checked_against_pinned_schema(
        self, complete_blueprint_dict
    ):
        """Test that `nrpf_rst` (removed in ucla-roms 0.5.0) is rejected for a
        0.5.0 pin but accepted for an older pin.
        """
        complete_blueprint_dict["namelist_overrides"] = {
            "basic_output_settings": {"nrpf_rst": 1}
        }

        complete_blueprint_dict["code"]["roms"]["branch"] = "v0.5.0"
        with pytest.raises(ValidationError, match="nrpf_rst"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        complete_blueprint_dict["code"]["roms"]["branch"] = "v0.4.9"
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.namelist_overrides["basic_output_settings"]["nrpf_rst"] == 1

    def test_unknown_names_warn_for_unpinned_ref(self, complete_blueprint_dict):
        """Test that unknown names only warn when `code.roms` is an unpinned
        ref (branch name), since the schema is a best guess.
        """
        complete_blueprint_dict["namelist_overrides"] = {"not_a_group": {"dt": 1}}
        with pytest.warns(UserWarning, match="not_a_group"):
            bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.namelist_overrides == {"not_a_group": {"dt": 1}}

    def test_valid_names_no_warning_for_unpinned_ref(self, complete_blueprint_dict):
        """Test that valid overrides on an unpinned ref validate silently."""
        complete_blueprint_dict["namelist_overrides"] = {"time_stepping": {"dt": 30.0}}
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_np_xi_conflict_rejected_even_unpinned(self, complete_blueprint_dict):
        """Test that a `param_settings.np_xi`/`np_eta` conflict with
        `partitioning` is an error regardless of schema certainty.
        """
        n_procs_x = complete_blueprint_dict["partitioning"]["n_procs_x"]
        complete_blueprint_dict["namelist_overrides"] = {
            "param_settings": {"np_xi": n_procs_x + 1}
        }
        with pytest.raises(
            ValidationError, match="conflicts with the blueprint partitioning"
        ):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_np_xi_matching_value_accepted(self, complete_blueprint_dict):
        """Test that `np_xi`/`np_eta` overrides matching `partitioning` pass."""
        complete_blueprint_dict["namelist_overrides"] = {
            "param_settings": {
                "np_xi": complete_blueprint_dict["partitioning"]["n_procs_x"]
            }
        }
        UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_pio_settings_override_valid_for_unpinned_ref(
        self, complete_blueprint_dict
    ):
        """Test that a `pio_settings` override validates silently for an
        unpinned `code.roms` ref: the fallback schema for an unpinned ref is
        the latest (`RomsNamelistV0_18_0`), which inherits `&pio_settings`
        from `RomsNamelistV0_6_0`.
        """
        complete_blueprint_dict["namelist_overrides"] = {
            "pio_settings": {"pio_stride": 4}
        }
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.namelist_overrides == {"pio_settings": {"pio_stride": 4}}

    def test_pio_settings_override_rejected_for_0_5_0_pin(
        self, complete_blueprint_dict
    ):
        """Test that a `pio_settings` override is rejected for a `code.roms`
        pin at 0.5.0, since `&pio_settings` was added in ucla-roms 0.6.0.
        """
        complete_blueprint_dict["code"]["roms"]["branch"] = "v0.5.0"
        complete_blueprint_dict["namelist_overrides"] = {
            "pio_settings": {"pio_stride": 4}
        }
        with pytest.raises(ValidationError, match="pio_settings"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_cdr_lite_output_settings_override_valid_for_unpinned_ref(
        self, complete_blueprint_dict
    ):
        """Test that a `cdr_lite_output_settings` override validates silently
        for an unpinned `code.roms` ref: the fallback schema for an unpinned
        ref is the latest (`RomsNamelistV0_18_0`), which has
        `&cdr_lite_output_settings`.
        """
        complete_blueprint_dict["namelist_overrides"] = {
            "cdr_lite_output_settings": {"wrt_alk": False}
        }
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.namelist_overrides == {"cdr_lite_output_settings": {"wrt_alk": False}}

    def test_cdr_tracer_output_settings_override_warns_for_unpinned_ref(
        self, complete_blueprint_dict
    ):
        """Test that a `cdr_tracer_output_settings` override only warns for an
        unpinned `code.roms` ref: the latest schema (`RomsNamelistV0_18_0`)
        renamed it to `&cdr_lite_output_settings`.
        """
        complete_blueprint_dict["namelist_overrides"] = {
            "cdr_tracer_output_settings": {"wrt_alk": False}
        }
        with pytest.warns(UserWarning, match="cdr_tracer_output_settings"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_cdr_tracer_output_settings_override_valid_for_0_8_0_pin(
        self, complete_blueprint_dict
    ):
        """Test that a `cdr_tracer_output_settings` override validates for a
        `code.roms` pin at 0.8.0 (`RomsNamelistV0_7_0`, which still has
        `&cdr_tracer_output_settings`), while `cdr_lite_output_settings` is
        rejected as not yet existing.
        """
        complete_blueprint_dict["code"]["roms"]["branch"] = "v0.8.0"
        complete_blueprint_dict["namelist_overrides"] = {
            "cdr_tracer_output_settings": {"wrt_alk": False}
        }
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.namelist_overrides == {
            "cdr_tracer_output_settings": {"wrt_alk": False}
        }

        complete_blueprint_dict["namelist_overrides"] = {
            "cdr_lite_output_settings": {"wrt_alk": False}
        }
        with pytest.raises(ValidationError, match="cdr_lite_output_settings"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_cdr_tracer_output_settings_override_rejected_for_0_9_0_pin(
        self, complete_blueprint_dict
    ):
        """Test that a `cdr_tracer_output_settings` override is rejected for a
        `code.roms` pin at 0.9.0, where it was renamed to
        `&cdr_lite_output_settings`.
        """
        complete_blueprint_dict["code"]["roms"]["branch"] = "v0.9.0"
        complete_blueprint_dict["namelist_overrides"] = {
            "cdr_tracer_output_settings": {"wrt_alk": False}
        }
        with pytest.raises(ValidationError, match="cdr_tracer_output_settings"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_cdr_tracer_output_settings_override_rejected_for_0_6_1_pin(
        self, complete_blueprint_dict
    ):
        """Test that a `cdr_tracer_output_settings` override is rejected for a
        `code.roms` pin at 0.6.1, since `&cdr_tracer_output_settings` was
        added in ucla-roms 0.7.0.
        """
        complete_blueprint_dict["code"]["roms"]["branch"] = "v0.6.1"
        complete_blueprint_dict["namelist_overrides"] = {
            "cdr_tracer_output_settings": {"wrt_alk": False}
        }
        with pytest.raises(ValidationError, match="cdr_tracer_output_settings"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)


class TestCompileTimeCode:
    """`code.compile_time` is required where the pinned release reads `cppdefs.opt`."""

    @pytest.mark.parametrize(
        ("pin", "valid"),
        [
            ("0.16.0", False),
            ("v0.11.0", False),
            ("0.17.0", True),
            ("main", True),
            ("a" * 40, True),
        ],
    )
    def test_required_for_a_release_that_reads_cppdefs_opt(
        self, complete_blueprint_dict, pin: str, valid: bool
    ):
        """An old release tag needs it; `0.17.0`, a branch and a hash do not (the
        build checks the last two once the pin is resolved).
        """
        complete_blueprint_dict["code"]["roms"]["branch"] = pin
        complete_blueprint_dict["code"].pop("compile_time")

        if valid:
            assert UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        else:
            with pytest.raises(
                ValidationError, match="code.compile_time is required"
            ) as exc:
                UclaRomsBlueprint.model_validate(complete_blueprint_dict)
            assert pin in str(exc.value)

    def test_given_for_an_old_release_is_valid(self, complete_blueprint_dict):
        """An old release tag with compile-time code validates."""
        complete_blueprint_dict["code"]["roms"]["branch"] = "0.16.0"
        assert complete_blueprint_dict["code"]["compile_time"]

        assert UclaRomsBlueprint.model_validate(complete_blueprint_dict)


class TestPartitioningParameterSet:
    """Tests for the `PartitioningParameterSet` validation rules."""

    def test_locked_without_hash_rejected(self):
        """Test that the inherited `ParameterSet` locked/hash rule still applies."""
        with pytest.raises(
            ValidationError, match="A locked parameter set must include a hash"
        ):
            PartitioningParameterSet(locked=True, n_procs_x=2, n_procs_y=2)

    def test_runtime_parameter_set_locked_without_hash_rejected(self):
        """Test that `RuntimeParameterSet` no longer shadows the inherited
        `ParameterSet` locked/hash rule with its own same-named validator.
        """
        with pytest.raises(
            ValidationError, match="A locked parameter set must include a hash"
        ):
            RuntimeParameterSet(
                locked=True,
                start_date="2020-01-01",
                end_date="2020-01-02",
            )

    def test_auto_tiling_with_use_pio_and_n_cores_valid(self):
        """Test that `auto_tiling` with `use_pio` and `n_cores` validates."""
        pps = PartitioningParameterSet(use_pio=True, auto_tiling=True, n_cores=16)
        assert pps.n_cores == 16

    def test_auto_tiling_without_use_pio_rejected(self):
        """Test that `auto_tiling` without `use_pio` is rejected."""
        with pytest.raises(ValidationError, match="auto_tiling requires use_pio"):
            PartitioningParameterSet(auto_tiling=True, n_cores=16)

    def test_missing_procs_without_auto_tiling_rejected(self):
        """Test that omitting `n_procs_x`/`n_procs_y` without `auto_tiling`
        is rejected.
        """
        with pytest.raises(
            ValidationError, match="n_procs_x and n_procs_y are required"
        ):
            PartitioningParameterSet()

    def test_n_cores_without_auto_tiling_rejected(self):
        """Test that supplying `n_cores` without `auto_tiling` is rejected."""
        with pytest.raises(
            ValidationError, match="n_cores is only accepted with auto_tiling"
        ):
            PartitioningParameterSet(n_procs_x=2, n_procs_y=2, n_cores=4)

    def test_all_three_consistent_accepted(self):
        """Test that `n_cores` consistent with `n_procs_x * n_procs_y` validates."""
        pps = PartitioningParameterSet(
            use_pio=True,
            auto_tiling=True,
            n_procs_x=4,
            n_procs_y=4,
            n_cores=16,
        )
        assert pps.n_cores == 16

    def test_all_three_inconsistent_rejected(self):
        """Test that `n_cores` inconsistent with `n_procs_x * n_procs_y` is rejected."""
        with pytest.raises(ValidationError, match="n_cores must equal"):
            PartitioningParameterSet(
                use_pio=True,
                auto_tiling=True,
                n_procs_x=4,
                n_procs_y=4,
                n_cores=99,
            )

    def test_multiple_violations_all_reported(self):
        """Test that simultaneous violations are all included in a single error."""
        with pytest.raises(ValidationError) as exc_info:
            PartitioningParameterSet(
                auto_tiling=True,
                n_procs_x=4,
                n_procs_y=4,
                n_cores=99,
            )
        msg = str(exc_info.value)
        assert "auto_tiling requires use_pio" in msg
        assert "n_cores must equal" in msg


class TestCpusNeeded:
    """Tests for the `cpus_needed` property on `UclaRomsBlueprint`."""

    def test_returns_product_of_procs_by_default(self, complete_blueprint_dict):
        """Test that `cpus_needed` returns `n_procs_x * n_procs_y` by default."""
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.cpus_needed == (bp.partitioning.n_procs_x * bp.partitioning.n_procs_y)
        assert bp.compute_needs.tasks == bp.cpus_needed
        assert bp.compute_needs.gpu_tasks == 0

    def test_returns_n_cores_when_set(self, complete_blueprint_dict):
        """Test that `cpus_needed` returns `n_cores` when it is set."""
        complete_blueprint_dict["partitioning"] = {
            "use_pio": True,
            "auto_tiling": True,
            "n_cores": 16,
        }
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.cpus_needed == 16
        assert bp.compute_needs.tasks == 16


class TestProcessorGrid:
    """Tests for the `processor_grid` property on `UclaRomsBlueprint`."""

    def test_is_the_partitioning_pair(self, complete_blueprint_dict):
        """The processor grid is the partitioning's processes along x and y."""
        complete_blueprint_dict["partitioning"].update(n_procs_x=3, n_procs_y=2)
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.processor_grid == (3, 2)

    def test_is_unset_when_auto_tiling_chooses(self, complete_blueprint_dict):
        """With `auto_tiling` and only `n_cores`, no processor grid is declared."""
        complete_blueprint_dict["partitioning"] = {
            "use_pio": True,
            "auto_tiling": True,
            "n_cores": 16,
        }
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.processor_grid == (None, None)

    def test_is_derived_not_a_field(self, complete_blueprint_dict):
        """The property adds nothing to the blueprint's fields, dump or schema."""
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert "processor_grid" not in UclaRomsBlueprint.model_fields
        assert "processor_grid" not in bp.model_dump()
        assert (
            "processor_grid" not in UclaRomsBlueprint.model_json_schema()["properties"]
        )


@dataclass(frozen=True)
class _InputsOnly:
    """A stand-in blueprint offering only what `RomsInputsBlueprint` names.

    It is not a `UclaRomsBlueprint` and has no `partitioning`: the input adapters
    must work from the protocol's members alone.
    """

    code: object
    grid: Dataset
    initial_conditions: Dataset
    forcing: ForcingConfiguration
    cdr_forcing: Dataset | None
    nesting_info: dict[str, Dataset]
    processor_grid: tuple[int | None, int | None]


class TestInputAdaptersOnTheProtocol:
    """The input adapters read a `RomsInputsBlueprint`, not a `UclaRomsBlueprint`."""

    @pytest.fixture
    def stand_in(self, complete_blueprint_dict) -> _InputsOnly:
        """A stand-in with a partitioned grid, one partitioned boundary file and a
        processor grid that differs from the real blueprint's partitioning.
        """
        complete_blueprint_dict["grid"]["data"][0]["partitioned"] = True
        complete_blueprint_dict["forcing"]["boundary"]["data"][1]["partitioned"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert (bp.partitioning.n_procs_x, bp.partitioning.n_procs_y) == (3, 3)
        return _InputsOnly(
            code=bp.code,
            grid=bp.grid,
            initial_conditions=bp.initial_conditions,
            forcing=bp.forcing,
            cdr_forcing=bp.cdr_forcing,
            nesting_info=bp.nesting_info,
            processor_grid=(5, 7),
        )

    def test_partitioned_dataset_takes_the_processor_grid(self, stand_in):
        """A partitioned dataset is split for the model's processor grid."""
        with mock.patch("cstar.applications.ucla_roms.adapter.ROMSModelGrid") as grid:
            GridAdapter(stand_in).adapt()

        assert grid.call_args.kwargs["source_np_xi"] == 5
        assert grid.call_args.kwargs["source_np_eta"] == 7

    def test_unpartitioned_dataset_has_no_source_partitioning(self, stand_in):
        """An unpartitioned dataset carries no source partitioning."""
        with mock.patch(
            "cstar.applications.ucla_roms.adapter.ROMSInitialConditions"
        ) as initial_conditions:
            InitialConditionAdapter(stand_in).adapt()

        assert initial_conditions.call_args.kwargs["source_np_xi"] is None
        assert initial_conditions.call_args.kwargs["source_np_eta"] is None

    def test_each_dataset_of_a_list_is_judged_alone(self, stand_in):
        """Only the partitioned entry of a forcing list takes the processor grid."""
        with mock.patch(
            "cstar.applications.ucla_roms.adapter.ROMSBoundaryForcing"
        ) as boundary:
            BoundaryForcingAdapter(stand_in).adapt()

        assert [
            (c.kwargs["source_np_xi"], c.kwargs["source_np_eta"])
            for c in boundary.call_args_list
        ] == [(None, None), (5, 7)]

    def test_additional_code_is_read_by_name(self, stand_in):
        """`AddtlCodeAdapter` reads the repository named by `key` from `code`."""
        with mock.patch(
            "cstar.applications.ucla_roms.adapter.AdditionalCode"
        ) as additional_code:
            AddtlCodeAdapter(stand_in, "run_time").adapt()

        assert additional_code.call_args.kwargs["subdir"] == (
            "wales-toy-domain/roms_runtime_code"
        )
        assert additional_code.call_args.kwargs["files"] == [
            "namelist.nml",
            "marbl_in",
        ]

    def test_a_ucla_roms_blueprint_gives_the_same_datasets(
        self, complete_blueprint_dict
    ):
        """A real blueprint, whose processor grid is its partitioning, is adapted
        as it was before the adapters took the protocol.
        """
        complete_blueprint_dict["grid"]["data"][0]["partitioned"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        with mock.patch("cstar.applications.ucla_roms.adapter.ROMSModelGrid") as grid:
            GridAdapter(bp).adapt()

        assert grid.call_args.kwargs["source_np_xi"] == bp.partitioning.n_procs_x
        assert grid.call_args.kwargs["source_np_eta"] == bp.partitioning.n_procs_y


class TestProvenance:
    """Tests for the `provenance` block `UclaRomsBlueprint` inherits."""

    def test_defaults_to_empty(self, complete_blueprint_dict):
        """Test that a blueprint without a `provenance` block validates."""
        assert "provenance" not in complete_blueprint_dict
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.provenance == Provenance()

    def test_validates_with_a_provenance_block(self, complete_blueprint_dict):
        """Test that a blueprint carrying `provenance` validates and keeps it."""
        complete_blueprint_dict["provenance"] = {
            "generated_at": "2026-10-06T17:40:12Z",
            "generated_by": {
                "tool": "forge",
                "id": "3f9c2a7e-5b1d-4c8e-9a0f-1d2e3f4a5b6c",
                "system": "perlmutter",
                "versions": {"cstar-ocean": "0.16.0", "roms-tools": "3.2.1"},
                "run_id": "chunked-iceland",
            },
            "derived_from": [
                {"kind": "Blueprint", "application": "forge", "name": "wio-toy"},
                {"kind": "DomainSpec", "name": "wio-toy", "origin": "catalog"},
            ],
        }
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        assert bp.provenance.generated_by.tool == "forge"
        assert bp.provenance.generated_by.id == "3f9c2a7e-5b1d-4c8e-9a0f-1d2e3f4a5b6c"
        assert bp.provenance.derived_from == [
            BlueprintIdentity(kind="Blueprint", application="forge", name="wio-toy"),
            CatalogSpecRef(kind="DomainSpec", name="wio-toy", origin="catalog"),
        ]

    def test_unknown_provenance_field_is_rejected(self, complete_blueprint_dict):
        """Test that `provenance` accepts only the fields it declares."""
        complete_blueprint_dict["provenance"] = {"notes": "anything"}
        with pytest.raises(ValidationError, match="notes"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)


@pytest.mark.parametrize(
    ("application", "schema_version", "published"),
    [
        ("roms_marbl", "3.0.0", "roms_marbl/roms_marbl_schema.3.0.0.json"),
        ("roms_marbl", "3.2.0", "roms_marbl/roms_marbl_schema.3.2.0.json"),
        ("ucla_roms", "3.2.0", "roms_marbl/roms_marbl_schema.3.2.0.json"),
        ("roms_marbl", "3.3.0", "ucla_roms/ucla_roms_schema.3.3.0.json"),
        ("ucla_roms", "3.3.0", "ucla_roms/ucla_roms_schema.3.3.0.json"),
    ],
)
def test_schema_header_names_a_published_schema(
    complete_blueprint_dict: dict[str, Any],
    application: str,
    schema_version: str,
    published: str,
) -> None:
    """A blueprint of a version published under the earlier name keeps naming
    that schema when it is written back; a current one names the new schema.
    """
    complete_blueprint_dict |= {
        "application": application,
        "schema_version": schema_version,
    }
    bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    header = bp.model_dump(mode="json")["$schema"]

    assert header.endswith(f"/docs/schemas/bp/{published}")
    repo_root = Path(cstar.__file__).resolve().parents[1]
    assert (repo_root / "docs" / "schemas" / "bp" / published).is_file()


class TestCarbonateSensitivity:
    """Tests for the `forcing.carbonate_sensitivity` field and its adapter."""

    @pytest.fixture
    def with_sensitivity(self, complete_blueprint_dict) -> dict[str, Any]:
        """The complete blueprint with a two-file carbonate sensitivity forcing."""
        complete_blueprint_dict["forcing"]["carbonate_sensitivity"] = {
            "documentation": "cdrgas output of the control run",
            "data": [
                {"location": "https://example.com/ctl_cdrgas.1.nc", "hash": "abc"},
                {
                    "location": "https://example.com/ctl_cdrgas.2.000.nc",
                    "partitioned": True,
                },
            ],
        }
        return complete_blueprint_dict

    def test_schema_version(self):
        """Adding the optional field was a minor bump of the schema, to 3.3.0."""
        current = UclaRomsBlueprint.model_fields["schema_version"].default
        assert tuple(int(part) for part in current.split(".")) >= (3, 3, 0)

    def test_defaults_to_none(self, complete_blueprint_dict):
        """A blueprint without the field validates, with no sensitivity forcing."""
        assert "carbonate_sensitivity" not in complete_blueprint_dict["forcing"]
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.forcing.carbonate_sensitivity is None

    def test_round_trips(self, with_sensitivity):
        """The field survives serialization to YAML and validation back."""
        bp = UclaRomsBlueprint.model_validate(with_sensitivity)
        assert bp.forcing.carbonate_sensitivity is not None
        assert len(bp.forcing.carbonate_sensitivity) == 2

        reloaded = UclaRomsBlueprint.model_validate(yaml.safe_load(model_to_yaml(bp)))

        assert (
            reloaded.forcing.carbonate_sensitivity == bp.forcing.carbonate_sensitivity
        )

    def test_unknown_forcing_key_is_still_rejected(self, complete_blueprint_dict):
        """The forcing block stays strict: only declared keys are accepted."""
        complete_blueprint_dict["forcing"]["carbonate_sensitivities"] = {"data": []}
        with pytest.raises(ValidationError, match="carbonate_sensitivities"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_adapter_returns_none_when_absent(self, complete_blueprint_dict):
        """No `forcing.carbonate_sensitivity`, no datasets (not an empty list)."""
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert CarbonateSensitivityAdapter(bp).adapt() is None

    def test_adapter_builds_one_dataset_per_entry(self, with_sensitivity):
        """Each `data` entry becomes a `ROMSCarbonateSensitivity`; a partitioned
        entry takes the blueprint's processor grid as its source partitioning,
        and a hash is passed through only when the entry has one.
        """
        bp = UclaRomsBlueprint.model_validate(with_sensitivity)
        n_x, n_y = bp.partitioning.n_procs_x, bp.partitioning.n_procs_y

        with mock.patch(
            "cstar.applications.ucla_roms.adapter.ROMSCarbonateSensitivity"
        ) as mock_dataset:
            datasets = CarbonateSensitivityAdapter(bp).adapt()

        assert datasets == [mock_dataset.return_value, mock_dataset.return_value]
        assert mock_dataset.call_args_list == [
            mock.call(
                location="https://example.com/ctl_cdrgas.1.nc",
                file_hash="abc",
                start_date=None,
                end_date=None,
                source_np_xi=None,
                source_np_eta=None,
            ),
            mock.call(
                location="https://example.com/ctl_cdrgas.2.000.nc",
                file_hash=None,
                start_date=None,
                end_date=None,
                source_np_xi=n_x,
                source_np_eta=n_y,
            ),
        ]


class TestOfflinePhysics:
    """Tests for the `forcing.offline_physics` field and its adapter."""

    @pytest.fixture
    def with_physics(self, complete_blueprint_dict) -> dict[str, Any]:
        """The complete blueprint with a two-file offline physics forcing."""
        complete_blueprint_dict["forcing"]["offline_physics"] = {
            "documentation": "history of the online run",
            "data": [
                {"location": "https://example.com/his.1.nc", "hash": "abc"},
                {"location": "https://example.com/his.2.000.nc", "partitioned": True},
            ],
        }
        return complete_blueprint_dict

    def test_schema_version_and_published_schema(self):
        """The optional field was a minor bump to 4.1.0, with its schema published."""
        current = UclaRomsBlueprint.model_fields["schema_version"].default
        assert tuple(int(part) for part in current.split(".")) >= (4, 1, 0)
        repo_root = Path(cstar.__file__).resolve().parents[1]
        published = repo_root / "docs/schemas/bp/ucla_roms/ucla_roms_schema.4.1.0.json"
        assert "offline_physics" in published.read_text()

    def test_defaults_to_none(self, complete_blueprint_dict):
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.forcing.offline_physics is None
        assert "offline_physics" not in model_to_yaml(bp)
        assert OfflinePhysicsAdapter(bp).adapt() is None

    def test_round_trips(self, with_physics):
        bp = UclaRomsBlueprint.model_validate(with_physics)
        assert bp.forcing.offline_physics is not None
        assert len(bp.forcing.offline_physics) == 2

        reloaded = UclaRomsBlueprint.model_validate(yaml.safe_load(model_to_yaml(bp)))

        assert reloaded.forcing.offline_physics == bp.forcing.offline_physics

    def test_adapter_builds_one_dataset_per_entry(self, with_physics):
        """A partitioned entry takes the blueprint's processor grid as its source
        partitioning; a hash is passed through only when the entry has one.
        """
        bp = UclaRomsBlueprint.model_validate(with_physics)
        n_x, n_y = bp.partitioning.n_procs_x, bp.partitioning.n_procs_y

        with mock.patch(
            "cstar.applications.ucla_roms.adapter.ROMSOfflinePhysics"
        ) as mock_dataset:
            datasets = OfflinePhysicsAdapter(bp).adapt()

        assert datasets == [mock_dataset.return_value, mock_dataset.return_value]
        assert mock_dataset.call_args_list == [
            mock.call(
                location="https://example.com/his.1.nc",
                file_hash="abc",
                start_date=None,
                end_date=None,
                source_np_xi=None,
                source_np_eta=None,
            ),
            mock.call(
                location="https://example.com/his.2.000.nc",
                file_hash=None,
                start_date=None,
                end_date=None,
                source_np_xi=n_x,
                source_np_eta=n_y,
            ),
        ]


class TestOfflineFluxCorrection:
    """Tests for the `forcing.offline_flux_correction` field and its adapter."""

    @pytest.fixture
    def with_correction(self, complete_blueprint_dict) -> dict[str, Any]:
        """The complete blueprint with one offline flux-correction file."""
        complete_blueprint_dict["forcing"]["offline_flux_correction"] = {
            "documentation": "correction for the online run",
            "data": [
                {
                    "location": "https://example.com/cor.1.000.nc",
                    "hash": "abc",
                    "partitioned": True,
                }
            ],
        }
        return complete_blueprint_dict

    def test_published_schema_has_the_field(self):
        repo_root = Path(cstar.__file__).resolve().parents[1]
        published = repo_root / "docs/schemas/bp/ucla_roms/ucla_roms_schema.4.1.0.json"
        assert "offline_flux_correction" in published.read_text()

    def test_defaults_to_none(self, complete_blueprint_dict):
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert bp.forcing.offline_flux_correction is None
        assert "offline_flux_correction" not in model_to_yaml(bp)
        assert OfflineFluxCorrectionAdapter(bp).adapt() is None

    def test_round_trips(self, with_correction):
        bp = UclaRomsBlueprint.model_validate(with_correction)
        assert bp.forcing.offline_flux_correction is not None

        reloaded = UclaRomsBlueprint.model_validate(yaml.safe_load(model_to_yaml(bp)))

        assert (
            reloaded.forcing.offline_flux_correction
            == bp.forcing.offline_flux_correction
        )

    def test_more_than_one_file_is_refused(self, with_correction):
        """ROMS reads exactly one file holding `du_cor0`."""
        with_correction["forcing"]["offline_flux_correction"]["data"].append(
            {"location": "https://example.com/cor2.nc"}
        )
        with pytest.raises(ValidationError, match="exactly one file holding du_cor0"):
            UclaRomsBlueprint.model_validate(with_correction)

    def test_adapter_builds_the_dataset(self, with_correction):
        bp = UclaRomsBlueprint.model_validate(with_correction)
        n_x, n_y = bp.partitioning.n_procs_x, bp.partitioning.n_procs_y

        with mock.patch(
            "cstar.applications.ucla_roms.adapter.ROMSOfflineFluxCorrection"
        ) as mock_dataset:
            datasets = OfflineFluxCorrectionAdapter(bp).adapt()

        assert datasets == [mock_dataset.return_value]
        assert mock_dataset.call_args_list == [
            mock.call(
                location="https://example.com/cor.1.000.nc",
                file_hash="abc",
                start_date=None,
                end_date=None,
                source_np_xi=n_x,
                source_np_eta=n_y,
            )
        ]


class TestBlueprintProblems:
    """`UclaRomsApplication.blueprint_problems` names what a ParallelIO build lacks."""

    @pytest.mark.usefixtures("no_pnetcdf")
    def test_use_pio_without_pnetcdf_is_a_problem(
        self, complete_blueprint_dict: dict[str, Any]
    ) -> None:
        """With ParallelIO on, a missing PNETCDFHOME is reported with the message
        the build would raise.
        """
        complete_blueprint_dict["partitioning"]["use_pio"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        problems = get_application(APP_NAME).blueprint_problems(bp)
        expected = PIOExternalCodeBase.dependency_problem()

        assert expected is not None
        assert "PNETCDFHOME not set" in expected
        assert list(problems) == [expected]

    def test_use_pio_with_dependencies_has_no_problem(
        self, complete_blueprint_dict: dict[str, Any]
    ) -> None:
        """With both locations set, a ParallelIO blueprint has no problem."""
        complete_blueprint_dict["partitioning"]["use_pio"] = True
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        with mock.patch.object(
            PIOExternalCodeBase, "_get_dependency_root", return_value="/prefix"
        ):
            assert not get_application(APP_NAME).blueprint_problems(bp)

    def test_without_pio_nothing_is_looked_up(
        self, complete_blueprint_dict: dict[str, Any]
    ) -> None:
        """Without ParallelIO, PnetCDF is not needed, so it is not looked up."""
        complete_blueprint_dict["partitioning"]["use_pio"] = False
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        with mock.patch.object(PIOExternalCodeBase, "dependency_problem") as lookup:
            assert not get_application(APP_NAME).blueprint_problems(bp)

        lookup.assert_not_called()


class TestCodebaseLocations:
    """Only the codebases C-Star clones must be remote repository URLs."""

    @pytest.mark.parametrize("section", ["roms", "marbl", "pio"])
    def test_local_codebase_is_refused(
        self, complete_blueprint_dict: dict[str, Any], section: str
    ) -> None:
        """A local `code.roms`, `code.marbl`, or `code.pio` fails validation."""
        complete_blueprint_dict["partitioning"]["use_pio"] = True
        complete_blueprint_dict["code"].setdefault(section, {"branch": "main"})
        complete_blueprint_dict["code"][section]["location"] = "/home/user/checkout"

        with pytest.raises(ValidationError) as excinfo:
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        errors = excinfo.value.errors()
        assert any(("code", section) == e["loc"][:2] for e in errors)
        assert "is not a remote repository URL" in str(excinfo.value)

    def test_local_run_and_compile_time_are_accepted(
        self, complete_blueprint_dict: dict[str, Any], tmp_path: Path
    ) -> None:
        """A local directory is still valid for `run_time` and `compile_time`."""
        for section in ("run_time", "compile_time"):
            complete_blueprint_dict["code"][section]["location"] = str(tmp_path)

        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)

        assert str(bp.code.run_time.location) == str(tmp_path)
        assert bp.code.compile_time is not None
        assert str(bp.code.compile_time.location) == str(tmp_path)


class TestNestingInfoChildren:
    @pytest.fixture
    def dataset(self) -> dict[str, Any]:
        return {"data": [{"location": "https://example.com/nest.nc"}]}

    @pytest.mark.parametrize("name", ["salish_sea", "a" * 21])
    def test_bad_child_name_rejected(self, complete_blueprint_dict, dataset, name):
        complete_blueprint_dict["nesting_info"] = {name: dataset}
        with pytest.raises(ValidationError, match="child name"):
            UclaRomsBlueprint.model_validate(complete_blueprint_dict)

    def test_two_children_validate(self, complete_blueprint_dict, dataset):
        complete_blueprint_dict["nesting_info"] = {
            "monterey": dataset,
            "salish": dataset,
        }
        bp = UclaRomsBlueprint.model_validate(complete_blueprint_dict)
        assert list(bp.nesting_info) == ["monterey", "salish"]
