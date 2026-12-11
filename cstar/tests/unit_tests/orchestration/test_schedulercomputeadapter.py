import pytest

from cstar.base.exceptions import CstarExpectationFailed
from cstar.orchestration.compute_environment import SchedulerComputeAdapter
from cstar.orchestration.models import KeyValueStore


@pytest.mark.parametrize(
    "compute_overrides",
    [
        pytest.param({}, id="empty overrides"),
        pytest.param(None, id="null overrides"),
    ],
)
def test_schedulercomputeadapter_adapt_null(
    compute_overrides: KeyValueStore | None,
) -> None:
    """Verify that an appropriate error is raised if the required model is null."""
    adapter = SchedulerComputeAdapter()

    with pytest.raises(
        CstarExpectationFailed, match="Compute overrides were not supplied"
    ):
        _ = adapter.adapt(compute_overrides)  # type: ignore


@pytest.mark.parametrize(
    "compute_overrides",
    [
        pytest.param(
            {"local": {"max_walltime": "00:10:00"}}, id="no applicable overrides"
        ),
        pytest.param({"scheduler": None}, id="null overrides"),
        pytest.param({"scheduler": {}}, id="empty scheduler overrides"),
    ],
)
def test_schedulercomputeadapter_adapt_empty_overrides(
    compute_overrides: KeyValueStore,
) -> None:
    """Verify the adapter signals it cannot attempt adaptation when no scheduler
    compute overrides can be located.
    """
    adapter = SchedulerComputeAdapter()

    with pytest.raises(CstarExpectationFailed, match="overrides were supplied"):
        _ = adapter.adapt(compute_overrides)  # type: ignore


def test_schedulercomputeadapter_adapt_happy_path() -> None:
    """Verify that values pased via the compute overrides held on a step results in a
    correctly configured compute spec being returned.
    """
    exp_walltime = "00:10:00"

    # provide SLURM and local to verify the adapter uses the SLURM overrides
    model: KeyValueStore = {
        "local": {"max_walltime": "00:05:00"},
        "scheduler": {"max_walltime": exp_walltime},
    }
    adapter = SchedulerComputeAdapter()

    result = adapter.adapt(model)

    assert result
    assert result.max_walltime == exp_walltime
    # assert result.force_kill_timeout == exp_fk_timeout
