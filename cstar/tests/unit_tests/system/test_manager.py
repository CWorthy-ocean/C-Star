import os
from collections.abc import Generator
from unittest import mock
from unittest.mock import patch

import pytest
from pydantic import ValidationError

from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
    ENV_CSTAR_SCHEDULER_QUEUE,
)
from cstar.system.environment import (
    CStarEnvironment,
    LmodEnvSettings,
    SchedulerSettingsBase,
    get_envfield_alias,
)
from cstar.system.manager import (
    CStarSystemManager,
    SystemContext,
    SystemSelection,
    SystemSource,
    registered_context,
)


@pytest.fixture
def mock_environment_vars() -> Generator[None, None, None]:
    """Fixture to mock environment variables.

    Configures the environment to simulate execution on Perlmutter.

    """
    with patch.dict(
        os.environ,
        {
            LmodEnvSettings.variable("SYSHOST"): "",
            LmodEnvSettings.variable("SYSTEM_NAME"): "Perlmutter",
        },
        clear=True,
    ) as _:
        yield _


class TestEnvironmentProperty:
    """Tests for the `environment` property of the `CStarSystemManager` class.

    Tests
    -----
    test_environment_initialization
        Validates that the `CStarEnvironment` object is correctly initialized with
        the expected attributes based on the system name.
    """

    @pytest.mark.usefixtures("mock_environment_vars")
    @pytest.mark.parametrize(
        ("system_ctx", "expected_attributes"),
        [
            (
                registered_context("expanse"),
                {
                    "mpi_exec_prefix": "srun --mpi=pmi2 --kill-on-bad-exit=1",
                    "compiler": "intel",
                },
            ),
            (
                registered_context("perlmutter"),
                {
                    "mpi_exec_prefix": "srun --kill-on-bad-exit=1",
                    "compiler": "gnu",
                },
            ),
            (
                registered_context("derecho"),
                {
                    "mpi_exec_prefix": "mpirun",
                    "compiler": "intel",
                },
            ),
            (
                registered_context("darwin_arm64"),
                {
                    "mpi_exec_prefix": "mpirun",
                    "compiler": "gnu",
                },
            ),
            (
                registered_context("linux_x86_64"),
                {
                    "mpi_exec_prefix": "mpirun",
                    "compiler": "gnu",
                },
            ),
        ],
    )
    def test_environment_initialization(
        self,
        system_ctx: type[SystemContext],
        expected_attributes: dict[str, str],
    ) -> None:
        """Verify that environment attributes are correctly initialized."""
        selection = SystemSelection(system_ctx, SystemSource.DETECTED)

        with mock.patch("cstar.system.manager.select_system", return_value=selection):
            system = CStarSystemManager()

        environment = system.environment

        # Compare the actual and expected attributes of the environment.
        assert isinstance(environment, CStarEnvironment)
        for attr, value in expected_attributes.items():
            assert getattr(environment, attr) == value


class TestSchedulerProperty:
    """Tests for the `scheduler` property of the `CStarSystemManager` class.

    Tests
    -----
    test_scheduler_caching
        Confirms that the scheduler property is cached after instantiation.
    """

    @pytest.mark.usefixtures("mock_environment_vars")
    def test_scheduler_caching(self) -> None:
        """Verify that the scheduler property is cached after first access."""
        system = CStarSystemManager()

        first_scheduler = system.scheduler
        second_scheduler = system.scheduler

        # Verify that the scheduler is cached
        assert first_scheduler is second_scheduler


@pytest.mark.parametrize(
    ("system_ctx", "required"),
    [
        pytest.param(
            registered_context("anvil"),
            {ENV_CSTAR_SCHEDULER_ACCOUNT, ENV_CSTAR_SCHEDULER_QUEUE},
            id="anvil",
        ),
        pytest.param(
            registered_context("bouchet"),
            {ENV_CSTAR_SCHEDULER_ACCOUNT, ENV_CSTAR_SCHEDULER_QUEUE},
            id="bouchet",
        ),
        pytest.param(registered_context("elja"), set(), id="elja"),
        pytest.param(
            registered_context("expanse"), {ENV_CSTAR_SCHEDULER_ACCOUNT}, id="expanse"
        ),
        pytest.param(registered_context("oscar"), set(), id="oscar"),
        pytest.param(registered_context("perlmutter"), set(), id="perlmutter"),
        pytest.param(
            registered_context("stampede3"), {ENV_CSTAR_SCHEDULER_QUEUE}, id="stampede3"
        ),
    ],
)
def test_slurm_system_required_settings(
    monkeypatch: pytest.MonkeyPatch,
    system_ctx: type[SystemContext],
    required: set[str],
) -> None:
    """Verify which SLURM settings each SLURM system requires, and that loading its
    settings with none set refuses exactly those (the run-start precondition).
    """
    for name in (
        ENV_CSTAR_SCHEDULER_ACCOUNT,
        ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
        ENV_CSTAR_SCHEDULER_QUEUE,
    ):
        monkeypatch.delenv(name, raising=False)
    klass = system_ctx.settings_klass()
    assert klass is not None
    assert issubclass(klass, SchedulerSettingsBase)

    assert klass.required_settings() == required

    refused: set[str] = set()
    try:
        klass()
    except ValidationError as ex:
        refused = {get_envfield_alias(klass, str(e["loc"][0])) for e in ex.errors()}
    assert refused == required
