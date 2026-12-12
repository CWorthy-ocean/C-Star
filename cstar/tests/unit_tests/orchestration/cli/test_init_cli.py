"""Tests for `cstar init`, the guided setup that follows an install."""

import os
import subprocess
import typing as t
from collections.abc import Callable
from pathlib import Path
from unittest.mock import patch

import pytest
import typer
from click.testing import Result
from typer.testing import CliRunner

from cstar.base.env import (
    BUNDLED_CATALOG_ROOT,
    ENV_CSTAR_CATALOG,
    ENV_CSTAR_CONFIG_HOME,
    ENV_CSTAR_DATA_HOME,
    ENV_CSTAR_LOG_LEVEL,
    ENV_CSTAR_PROJECT_HOME,
    ENV_CSTAR_RUNID,
    ENV_CSTAR_SYSTEM,
    REMOVED_SETTINGS,
    load_user_config,
    read_user_config,
)
from cstar.base.exceptions import CstarError, CstarUserConfigError
from cstar.base.feature import ENV_FF_DEVELOPER_MODE
from cstar.cli import init as init_module
from cstar.cli.cli import app as root_app
from cstar.cli.cli import attach_subcommands
from cstar.cli.environment import register_kernel, shell_init
from cstar.cli.environment.register_kernel import RegisterKernelError
from cstar.cli.environment.shell_init import Shell
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_ACCOUNT,
    ENV_CSTAR_SCHEDULER_GPU_QUEUE,
    ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
    ENV_CSTAR_SCHEDULER_QUEUE,
)
from cstar.system.environment import EnvSettingsBase
from cstar.system.manager import (
    CTX_REGISTRY,
    DOCS_DESCRIBE_CLUSTER_URL,
    SYSTEM_SKILL,
    SYSTEM_SKILL_HINT,
    SystemSelection,
    SystemSource,
    get_registered_sys_contexts,
    registered_context,
    registered_names,
    reload_system_files,
    system_stack,
)
from cstar.system.scheduler import SlurmPartition, SlurmScheduler
from cstar.system.spec import SYSTEMS_DIR_NAME
from cstar.system.toolchain import GpuNodes
from cstar.tests.unit_tests.orchestration.cli.conftest import FakeEntryPoint

MACOS_CONTEXT = registered_context("darwin_arm64")
"""The generic macOS context, read from its bundled system file."""
ANVIL_SETTINGS = registered_context("anvil").settings_klass()
"""A settings class requiring an account and a queue (Anvil's)."""
REAL_QUERY_SLURM = init_module.query_slurm
"""The SLURM lookup as written, captured before the autouse fixture stubs it."""
REAL_SELECT_SYSTEM = init_module.select_system
"""The system choice as written, captured before the autouse fixture stubs it."""
SCRATCH_VARIABLES = ("SCRATCH", "SCRATCH_DIR", "LOCAL_SCRATCH")
CLEARED_VARIABLES = (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_QUEUE,
    ENV_CSTAR_SCHEDULER_MAX_WALLTIME,
    ENV_CSTAR_PROJECT_HOME,
    ENV_CSTAR_CATALOG,
    "PROJECT",
    *SCRATCH_VARIABLES,
)
"""Variables a developer's shell may export that would change what `init` shows."""

FAKE_PREFIX = Path("/envs/cstar-env")
FAKE_KERNEL_PATH = Path("/kernels/cstar-env")
NEVER_WRITTEN = (
    *REMOVED_SETTINGS,
    ENV_CSTAR_CONFIG_HOME,
    ENV_CSTAR_RUNID,
    ENV_FF_DEVELOPER_MODE,
)
"""Names that must not appear anywhere in a file `init` writes."""


class FakeSlurmContext:
    """A SLURM system whose settings class requires an account and a queue."""

    name = "fakeslurm"
    compiler = "gnu"
    mpi_prefix = "srun"

    @classmethod
    def create_scheduler(cls) -> SlurmScheduler:
        return SlurmScheduler(
            queues=[SlurmPartition(name="regular")],
            primary_queue_name="regular",
            max_cpus_per_node=128,
        )

    @classmethod
    def settings_klass(cls) -> type[EnvSettingsBase] | None:
        return ANVIL_SETTINGS

    @classmethod
    def is_match(cls) -> bool:
        return False

    @classmethod
    def scratch_root(cls) -> None:
        return None


class FakeGpuSlurmContext(FakeSlurmContext):
    """A SLURM system that registers GPU nodes."""

    name = "fakegpuslurm"

    @classmethod
    def create_scheduler(cls) -> SlurmScheduler:
        return SlurmScheduler(
            queues=[SlurmPartition(name="regular"), SlurmPartition(name="gpuq")],
            primary_queue_name="regular",
            max_cpus_per_node=128,
            gpu=GpuNodes(4, "gpuq", {"--gpu-bind": "none"}, 128),
        )


class FakeUpperCaseSlurmContext(FakeSlurmContext):
    """A SLURM system that knows accounts only in upper case."""

    name = "fakeuppercaseslurm"

    @classmethod
    def create_scheduler(cls) -> SlurmScheduler:
        return SlurmScheduler(
            queues=[SlurmPartition(name="regular")],
            primary_queue_name="regular",
            upper_case_account=True,
        )


class Recorder:
    """What the fake shell and kernel installers were asked to do."""

    def __init__(self) -> None:
        self.installs: list[Shell] = []
        self.kernels: list[dict[str, t.Any]] = []


def use_context(
    monkeypatch: pytest.MonkeyPatch,
    context: t.Any,
    source: SystemSource = SystemSource.DETECTED,
    detected: str = "",
) -> None:
    """Make the class `context` the system, for `init` and for the scratch lookup."""
    selection = SystemSelection(context, source, detected)
    monkeypatch.setattr("cstar.cli.init.select_system", lambda: selection)
    monkeypatch.setattr("cstar.system.manager.get_system_context", lambda: context())


def raise_unknown_system() -> t.NoReturn:
    raise CstarError("C-Star does not recognise the system 'x'")


@pytest.fixture(autouse=True)
def safe_environment(monkeypatch: pytest.MonkeyPatch) -> Recorder:
    """Run every test on a laptop with no SLURM hints and no way to touch the
    developer's shell rc files or Jupyter.
    """
    for name in CLEARED_VARIABLES:
        monkeypatch.delenv(name, raising=False)

    use_context(monkeypatch, MACOS_CONTEXT)
    monkeypatch.setattr("cstar.cli.init.query_slurm", lambda args: [])
    monkeypatch.setattr("cstar.system.manager.visible_scheduler", lambda environ: "")

    recorder = Recorder()
    monkeypatch.setattr(shell_init, "detect_shell", lambda: Shell.ZSH)
    monkeypatch.setattr(shell_init, "_install", recorder.installs.append)
    monkeypatch.setattr(register_kernel, "_env_prefix", lambda: FAKE_PREFIX)

    def fake_register_kernel(**kwargs: t.Any) -> Path:
        recorder.kernels.append(kwargs)
        return FAKE_KERNEL_PATH

    monkeypatch.setattr(register_kernel, "register_kernel", fake_register_kernel)
    return recorder


@pytest.fixture
def run_init() -> Callable[..., Result]:
    """Invoke `cstar init` through the root app, each call as a fresh process would.

    The loader caches the file once per process and exports what it read, so
    after each call what it applied is removed from the environment and the
    cache is cleared; a second call in the same test then re-reads the file.
    """

    def run(*args: str, input: str | None = None) -> Result:
        result = CliRunner().invoke(root_app, ["init", *args], input=input, color=False)
        try:
            applied = load_user_config().applied
        except CstarUserConfigError:
            applied = {}
        for name in applied:
            os.environ.pop(name, None)
        load_user_config.cache_clear()
        return result

    return run


@pytest.fixture
def slurm(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the system a SLURM cluster."""
    use_context(monkeypatch, FakeSlurmContext)


@pytest.fixture
def gpu_slurm(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the system a SLURM cluster with GPU nodes."""
    use_context(monkeypatch, FakeGpuSlurmContext)


@pytest.fixture
def fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the system a generic context that C-Star fell back to."""
    use_context(monkeypatch, MACOS_CONTEXT, SystemSource.FALLBACK, detected="mycluster")


@pytest.fixture
def fake_slurm_system(monkeypatch: pytest.MonkeyPatch) -> None:
    """Register `FakeSlurmContext`, so naming it selects a SLURM system."""
    registry = t.cast("dict[str, t.Any]", CTX_REGISTRY)
    monkeypatch.setitem(registry, FakeSlurmContext.name, FakeSlurmContext)


@pytest.fixture
def laptop_data_home(monkeypatch: pytest.MonkeyPatch) -> None:
    """Leave CSTAR_DATA_HOME unexported so it resolves to its default."""
    monkeypatch.delenv(ENV_CSTAR_DATA_HOME)


def test_yes_on_a_laptop_writes_a_file_of_commented_examples(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    safe_environment: Recorder,
    laptop_data_home: None,
) -> None:
    """With nothing exported, `--yes` keeps every default, so no setting is set."""
    path = isolate_user_config

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "SLURM account" not in output
    assert path.is_file()
    assert read_user_config(path) == {}
    text = path.read_text()
    assert "# CSTAR_DEBUG_BUILD_MODE=" in text
    assert "# CSTAR_DISABLE_BUILD_CACHE=" in text
    assert "# CSTAR_DATA_HOME=" in text
    for name in NEVER_WRITTEN:
        assert name not in text
    assert "'cstar run cd' shell support" in output
    assert "The 'cstar run cd' command requires a shell function to operate." in output
    assert "Shell function: installed for zsh" in output
    assert "Jupyter kernel: registered (cstar-env)" in output
    assert safe_environment.installs == [Shell.ZSH]
    assert len(safe_environment.kernels) == 1


def test_yes_moves_an_exported_data_home_into_the_file(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
) -> None:
    """A value exported in the shell is written to the file, and the user is told
    the export line can go.
    """
    value = os.environ[ENV_CSTAR_DATA_HOME]

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert read_user_config(isolate_user_config) == {ENV_CSTAR_DATA_HOME: value}
    assert "remove the export line" in flatten_cli_output(result.output)


def test_interactive_laptop_run_applies_each_answer(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    safe_environment: Recorder,
) -> None:
    """Answering no to the gate walks the prompts: typed values override, an empty
    line keeps, and `n` skips shell and kernel.
    """
    path = isolate_user_config

    result = run_init(input="n\n/data/x\n/proj\n\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert read_user_config(path) == {
        ENV_CSTAR_DATA_HOME: "/data/x",
        ENV_CSTAR_PROJECT_HOME: "/proj",
    }
    assert "# CSTAR_CATALOG=" in path.read_text()
    assert "Shell function: skipped" in output
    assert "Jupyter kernel: skipped" in output
    assert safe_environment.installs == []
    assert safe_environment.kernels == []


def test_locations_gate_yes_keeps_every_value(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
) -> None:
    """Answering yes to the gate asks about no location and writes no location line."""
    path = isolate_user_config

    result = run_init(input="y\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Use C-Star's default locations?" in output
    assert "Answer no to choose each one." in output
    assert f"{ENV_CSTAR_DATA_HOME} [" not in output
    assert "Press Enter to keep a value" not in output
    assert read_user_config(path) == {}
    assert f"# {ENV_CSTAR_DATA_HOME}=" in path.read_text()


def test_locations_gate_names_explicit_values_and_moves_them_into_the_file(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
) -> None:
    """With a location set by the user the question is "Use these locations?", and
    yes keeps that value just as `--yes` does.
    """
    value = os.environ[ENV_CSTAR_DATA_HOME]

    result = run_init(input="y\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Use these locations?" in output
    assert "default locations?" not in output
    assert read_user_config(isolate_user_config) == {ENV_CSTAR_DATA_HOME: value}


def test_locations_gate_no_walks_each_location(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
) -> None:
    """Answering no to the gate prompts for each location in turn."""
    result = run_init(input="n\n/data/x\n-\n/cat\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Press Enter to keep a value" in output
    assert read_user_config(isolate_user_config) == {
        ENV_CSTAR_DATA_HOME: "/data/x",
        ENV_CSTAR_CATALOG: "/cat",
    }


def test_locations_gate_defaults_to_no_when_scratch_is_recommended(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    slurm: None,
) -> None:
    """On a cluster with no scratch file system the recommendation fires, and
    pressing Enter at the gate walks the prompts instead of accepting the home
    directory.
    """
    result = run_init(input="\n\n\n\n/scratch/me/cstar\n\n\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Recommended: no scratch file system was found" in output
    assert "Use C-Star's default locations? [y/N]" in output
    assert "Press Enter to keep a value" in output
    assert read_user_config(isolate_user_config) == {
        ENV_CSTAR_DATA_HOME: "/scratch/me/cstar"
    }


def test_yes_never_asks_the_locations_gate(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    laptop_data_home: None,
) -> None:
    """`--yes` answers the gate itself: no question, no hint, no prompts."""
    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "locations?" not in output
    assert "Answer no to choose each one." not in output
    assert "Press Enter to keep" not in output


def test_yes_on_slurm_keeps_exported_scheduler_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    slurm: None,
) -> None:
    """Exported account and queue move into the file; the walltime default is not pinned."""
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "m1234")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "regular")

    def query(args: t.Sequence[str]) -> list[str]:
        return ["m1234|regular", "m5678|"] if args[0] == "sacctmgr" else ["regular*"]

    monkeypatch.setattr("cstar.cli.init.query_slurm", query)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "m5678 (any partition)" in output
    assert "Press Enter to keep" not in output
    assert "SLURM account (required" not in output
    config = read_user_config(isolate_user_config)
    assert config[ENV_CSTAR_SCHEDULER_ACCOUNT] == "m1234"
    assert config[ENV_CSTAR_SCHEDULER_QUEUE] == "regular"
    assert ENV_CSTAR_SCHEDULER_MAX_WALLTIME not in config
    assert f"# {ENV_CSTAR_SCHEDULER_MAX_WALLTIME}=" in isolate_user_config.read_text()
    assert "remove the export line" in output


def test_yes_on_slurm_warns_about_unset_required_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    slurm: None,
) -> None:
    """Under `--yes` nothing is prompted, so an unset required setting is called out."""
    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert f"{ENV_CSTAR_SCHEDULER_ACCOUNT} is not set; a workplan run" in output
    assert f"{ENV_CSTAR_SCHEDULER_QUEUE} is not set; a workplan run" in output
    assert f"{ENV_CSTAR_SCHEDULER_MAX_WALLTIME} is not set" not in output


def test_interactive_slurm_run_sets_only_what_is_answered(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    slurm: None,
) -> None:
    """An empty answer keeps an unset setting unset, and `-` leaves a default unset."""
    result = run_init(input="m1234\n\n-\nn\n\n\n\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "SLURM account (required on this system)" in output
    assert "[48:00:00]" in output
    assert read_user_config(isolate_user_config) == {
        ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234"
    }


def test_plain_slurm_system_offers_no_gpu_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    slurm: None,
) -> None:
    """A system without GPU nodes prompts for nothing new and says nothing about GPUs."""
    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "GPU" not in output
    assert ENV_CSTAR_SCHEDULER_GPU_ACCOUNT not in output


def test_gpu_slurm_system_offers_optional_gpu_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    gpu_slurm: None,
) -> None:
    """GPU nodes add a hint and two optional prompts after the CPU settings."""
    result = run_init(input="m1234\n\n-\nm1234_g\n\nn\n\n\n\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert (
        "GPU jobs go to the `gpuq` queue on this system unless you set one." in output
    )
    assert (
        "SLURM account for GPU jobs (optional; defaults to the SLURM account)" in output
    )
    assert "Queue for GPU jobs (optional; defaults to gpuq)" in output
    assert read_user_config(isolate_user_config) == {
        ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234",
        ENV_CSTAR_SCHEDULER_GPU_ACCOUNT: "m1234_g",
    }


def test_yes_on_gpu_slurm_system_never_warns_about_unset_gpu_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    gpu_slurm: None,
) -> None:
    """The GPU account and queue are optional, so `--yes` does not call them out."""
    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "GPU jobs go to the `gpuq` queue" in output
    assert f"{ENV_CSTAR_SCHEDULER_GPU_ACCOUNT} is not set" not in output
    assert f"{ENV_CSTAR_SCHEDULER_GPU_QUEUE} is not set" not in output


def test_rerun_prefills_from_the_file_and_carries_other_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    slurm: None,
) -> None:
    """A re-run offers the file's values and keeps settings it does not prompt for."""
    path = isolate_user_config
    path.write_text(
        f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n{ENV_CSTAR_LOG_LEVEL}=DEBUG\n"
    )

    result = run_init(input="\n\n\nn\n\n\n\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "exists; this run reviews and updates it" in output
    assert "[m1234]" in output
    assert read_user_config(path) == {
        ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234",
        ENV_CSTAR_LOG_LEVEL: "DEBUG",
    }
    assert f"# {ENV_CSTAR_SCHEDULER_QUEUE}=" in path.read_text().splitlines()


def test_rerun_with_all_defaults_rewrites_the_file_identically(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
    slurm: None,
) -> None:
    """Accepting every default on a re-run leaves the file byte for byte the same."""
    path = isolate_user_config
    first = run_init(input="m1234\n\n\nn\n/data/my runs\n$HOME/proj\n\nn\nn\n")
    assert first.exit_code == 0, first.output
    before = path.read_text()

    second = run_init(input="\n\n\ny\nn\nn\n")

    assert second.exit_code == 0, second.output
    assert path.read_text() == before
    config = read_user_config(path)
    assert config[ENV_CSTAR_DATA_HOME] == "/data/my runs"
    assert config[ENV_CSTAR_PROJECT_HOME] == os.path.expandvars("$HOME/proj")
    assert f"{ENV_CSTAR_PROJECT_HOME}=$HOME/proj" in before


def test_whitespace_answer_keeps_the_value(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
) -> None:
    """An answer of only spaces is a blank answer, not an empty value."""
    result = run_init(input="n\n   \n\n\nn\nn\n")

    assert result.exit_code == 0, result.output
    assert read_user_config(isolate_user_config) == {}


def test_empty_exported_value_is_not_written(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A variable exported as empty counts as unset rather than pinning ``NAME=""``."""
    monkeypatch.setenv(ENV_CSTAR_DATA_HOME, "")

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert read_user_config(isolate_user_config) == {}


def test_dash_unsets_a_value_the_file_set(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
    slurm: None,
) -> None:
    """Answering `-` removes a setting the file previously held."""
    path = isolate_user_config
    path.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    result = run_init(input="-\n\n\nn\n\n\n\nn\nn\n")

    assert result.exit_code == 0, result.output
    assert read_user_config(path) == {}
    assert f"# {ENV_CSTAR_SCHEDULER_ACCOUNT}=" in path.read_text().splitlines()


def test_undetected_shell_reports_the_manual_command(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    safe_environment: Recorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """When no shell is detected nothing is installed, and the user is told how."""

    def no_shell() -> Shell:
        raise typer.BadParameter(
            "Unable to choose a supported shell: no shell was detected"
        )

    monkeypatch.setattr(shell_init, "detect_shell", no_shell)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "cstar env shell-init --install" in output
    assert "Shell function: not installed (shell not detected)" in output
    assert safe_environment.installs == []


def test_failed_shell_install_reports_the_manual_command(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """An install that exits non-zero is reported, not propagated."""

    def failing_install(shell: Shell) -> None:
        raise typer.Exit(1)

    monkeypatch.setattr(shell_init, "_install", failing_install)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "cstar env shell-init --install" in output
    assert "Shell function: not installed (see above)" in output


def test_kernel_is_skipped_outside_a_conda_environment(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    safe_environment: Recorder,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Without a conda prefix the kernel step is skipped without prompting."""

    def no_prefix() -> Path:
        raise RegisterKernelError("not in a conda env")

    monkeypatch.setattr(register_kernel, "_env_prefix", no_prefix)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Skipped: not in a conda env" in output
    assert "Jupyter kernel: skipped (not in a conda environment)" in output
    assert safe_environment.kernels == []


def test_kernel_registration_failure_is_reported(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A registration error is reported with the follow-up command; exit stays 0."""

    def failing(**kwargs: t.Any) -> Path:
        raise RegisterKernelError("ipykernel is not installed")

    monkeypatch.setattr(register_kernel, "register_kernel", failing)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Error: ipykernel is not installed" in output
    assert "cstar env register-kernel" in output
    assert "Jupyter kernel: not registered (see above)" in output


def test_kernel_write_failure_is_reported(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A kernelspec that cannot be written is reported like any other failure."""

    def failing(**kwargs: t.Any) -> Path:
        raise PermissionError("read-only kernels directory")

    monkeypatch.setattr(register_kernel, "register_kernel", failing)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Error: read-only kernels directory" in output
    assert "Jupyter kernel: not registered (see above)" in output


def test_unknown_system_skips_scheduler_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A system C-Star cannot choose gets no SLURM prompts, but the System section
    explains why and the file is still written.
    """
    monkeypatch.setattr("cstar.cli.init.select_system", raise_unknown_system)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "System: unknown; scheduler: none" in output
    assert "C-Star does not recognise the system 'x'" in output
    assert "Name the system to use." in output
    assert "C-Star does not recognise this system; scheduler settings are skipped." in (
        output
    )
    assert "SLURM account" not in output
    assert isolate_user_config.is_file()


def test_detected_system_has_no_system_section(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
) -> None:
    """A registered system is shown in the banner and never asked about."""
    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "System: darwin_arm64; scheduler: none" in output
    assert "Registered systems:" not in output


def test_fallback_names_the_generic_context_and_keeps_it_under_yes(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
) -> None:
    """The banner and the System section say which system was not recognised and
    list the registered ones; `--yes` keeps the fallback, so no `CSTAR_SYSTEM` line
    is written, and nothing is recommended without a visible scheduler.
    """
    path = isolate_user_config

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert (
        "System: darwin_arm64 (generic; 'mycluster' is not a registered system); "
        "scheduler: none"
    ) in output
    assert (
        "C-Star does not recognise 'mycluster' and uses the generic darwin_arm64 "
        "context, which submits no jobs."
    ) in output
    names = sorted(klass.name for klass in get_registered_sys_contexts())
    assert f"Registered systems: {', '.join(names)}" in output
    assert "without the warning other commands print, enter darwin_arm64." in output
    assert "Press Enter to keep" not in output
    assert "scheduler that the generic context cannot submit to" not in output
    assert "Recommended" not in output
    assert ENV_CSTAR_SYSTEM not in read_user_config(path)
    assert not any(
        line.startswith(f"{ENV_CSTAR_SYSTEM}=")
        for line in path.read_text().splitlines()
    )


def test_fallback_with_a_visible_scheduler_says_to_run_in_a_job_and_recommends_scratch(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    laptop_data_home: None,
    fallback: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A fallback on a machine that shows a scheduler the generic context cannot
    submit to says so, and treats the machine as a cluster for the scratch advice.
    """
    monkeypatch.setattr(
        "cstar.system.manager.visible_scheduler", lambda environ: "SLURM"
    )

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert (
        "This machine has a SLURM scheduler that the generic context cannot submit "
        "to: run ROMS inside a SLURM job"
    ) in output
    assert "batch script), not on a login node." in output
    assert "Recommended: no scratch file system was found" in output


def test_fallback_enter_keeps_the_generic_context_unpinned(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
) -> None:
    """Enter at the System prompt keeps what is in effect, so it writes nothing."""
    result = run_init(input="\ny\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Press Enter to keep the value in brackets" in output
    assert "Using " not in output
    assert read_user_config(isolate_user_config) == {}


def test_fallback_answered_with_the_generic_name_pins_it(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
) -> None:
    """Naming the generic context keeps it without the fallback warning."""
    result = run_init(input="darwin_arm64\ny\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Using darwin_arm64 (set by CSTAR_SYSTEM) for the rest of the setup." in (
        output
    )
    assert read_user_config(isolate_user_config) == {ENV_CSTAR_SYSTEM: "darwin_arm64"}


def test_fallback_answered_with_a_slurm_system_continues_with_its_prompts(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
    fake_slurm_system: None,
) -> None:
    """The name is normalised, written to the file, and the rest of the setup is
    that system's: the SLURM prompts follow.
    """
    result = run_init(input="  FakeSLURM  \nm1234\n\n\nn\n\n\n\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Using fakeslurm (set by CSTAR_SYSTEM) for the rest of the setup." in output
    assert "SLURM account (required on this system)" in output
    assert read_user_config(isolate_user_config) == {
        ENV_CSTAR_SYSTEM: "fakeslurm",
        ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234",
    }


def test_fallback_asks_again_after_an_unknown_name(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
    fake_slurm_system: None,
) -> None:
    """A name that is not registered is refused with the registered ones listed,
    and the prompt comes back until the answer is a registered system.
    """
    result = run_init(input="nope\nfakeslurm\nm1234\n\n\nn\n\n\n\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    names = ", ".join(registered_names())
    assert (
        f"'nope' is not a registered system; {ENV_CSTAR_SYSTEM} must name one of: "
        f"{names}."
    ) in output
    assert output.count(f"System ({ENV_CSTAR_SYSTEM}):") == 2
    assert read_user_config(isolate_user_config)[ENV_CSTAR_SYSTEM] == "fakeslurm"


def test_yes_keeps_a_bad_system_setting_and_skips_scheduler_settings(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A `CSTAR_SYSTEM` that names no registered system does not stop `init`: the
    error is shown, and `--yes` leaves the line for the user to fix.
    """
    monkeypatch.setattr("cstar.cli.init.select_system", REAL_SELECT_SYSTEM)
    path = isolate_user_config
    path.write_text(f"{ENV_CSTAR_SYSTEM}=nowhere\n")

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "System: unknown; scheduler: none" in output
    assert "'nowhere' is not a registered system" in output
    assert "scheduler settings are skipped" in output
    assert read_user_config(path)[ENV_CSTAR_SYSTEM] == "nowhere"
    assert f"{ENV_CSTAR_SYSTEM}=nowhere" in path.read_text().splitlines()


def test_dash_unsets_a_bad_system_setting_and_detects_the_system(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Answering `-` comments the bad line out and carries on with the system
    C-Star detects.
    """
    monkeypatch.setattr("cstar.cli.init.select_system", REAL_SELECT_SYSTEM)
    monkeypatch.setattr(
        "cstar.cli.init.detect_system",
        lambda: SystemSelection(MACOS_CONTEXT, SystemSource.DETECTED),
    )
    path = isolate_user_config
    path.write_text(f"{ENV_CSTAR_SYSTEM}=nowhere\n")

    result = run_init(input="-\ny\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "'nowhere' is not a registered system" in output
    assert "Using darwin_arm64 for the rest of the setup." in output
    assert "scheduler settings are skipped" not in output
    assert ENV_CSTAR_SYSTEM not in read_user_config(path)
    assert f"# {ENV_CSTAR_SYSTEM}=" in path.read_text().splitlines()


def test_yes_never_moves_a_bad_exported_system_into_the_file(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A `CSTAR_SYSTEM` exported in the shell that names no registered system is
    shown as the problem, and `--yes` does not copy it into the file.
    """
    monkeypatch.setattr("cstar.cli.init.select_system", REAL_SELECT_SYSTEM)
    monkeypatch.setenv(ENV_CSTAR_SYSTEM, "bogus")
    path = isolate_user_config

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "'bogus' is not a registered system" in output
    assert "scheduler settings are skipped" in output
    assert ENV_CSTAR_SYSTEM not in read_user_config(path)
    assert f"{ENV_CSTAR_SYSTEM}=bogus" not in path.read_text()
    assert f"{ENV_CSTAR_SYSTEM}: exported in your shell" not in output
    assert f"{ENV_CSTAR_SYSTEM}=bogus" not in output


def test_enter_does_not_accept_a_bad_system_setting(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Enter keeps the value in effect, which here names no registered system, so
    the prompt says so and asks again until the answer is a registered system.
    """
    monkeypatch.setattr("cstar.cli.init.select_system", REAL_SELECT_SYSTEM)
    path = isolate_user_config
    path.write_text(f"{ENV_CSTAR_SYSTEM}=bogus\n")

    result = run_init(input="\ndarwin_arm64\ny\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert (
        f"{ENV_CSTAR_SYSTEM}=bogus names no registered system; name one, or type - "
        "to unset it."
    ) in output
    assert output.count(f"System ({ENV_CSTAR_SYSTEM}) [bogus]:") == 2
    assert "Using darwin_arm64 (set by CSTAR_SYSTEM) for the rest of the setup." in (
        output
    )
    assert read_user_config(path)[ENV_CSTAR_SYSTEM] == "darwin_arm64"
    assert f"{ENV_CSTAR_SYSTEM}=bogus" not in path.read_text()


def test_retyping_a_bad_system_setting_asks_again_until_it_is_unset(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Typing the value in effect is the same as pressing Enter: it names no
    registered system, so the prompt asks again, and `-` then unsets it.
    """
    monkeypatch.setattr("cstar.cli.init.select_system", REAL_SELECT_SYSTEM)
    monkeypatch.setattr(
        "cstar.cli.init.detect_system",
        lambda: SystemSelection(MACOS_CONTEXT, SystemSource.DETECTED),
    )
    path = isolate_user_config
    path.write_text(f"{ENV_CSTAR_SYSTEM}=bogus\n")

    result = run_init(input="bogus\n-\ny\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    message = f"{ENV_CSTAR_SYSTEM}=bogus names no registered system"
    assert output.count(message) == 1
    assert output.count(f"System ({ENV_CSTAR_SYSTEM}) [bogus]:") == 2
    assert "Using darwin_arm64 for the rest of the setup." in output
    assert ENV_CSTAR_SYSTEM not in read_user_config(path)
    assert f"# {ENV_CSTAR_SYSTEM}=" in path.read_text().splitlines()


def test_recommends_scratch_on_slurm_without_a_scratch_file_system(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    laptop_data_home: None,
    slurm: None,
) -> None:
    """A cluster with no scratch variable gets the recommendation."""
    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert "Recommended: no scratch file system was found" in flatten_cli_output(
        result.output
    )


def test_no_scratch_recommendation_on_a_laptop(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    laptop_data_home: None,
) -> None:
    """Without a scheduler there is nothing to recommend."""
    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert "Recommended" not in flatten_cli_output(result.output)


def test_scratch_variable_replaces_the_recommendation(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    laptop_data_home: None,
    monkeypatch: pytest.MonkeyPatch,
    slurm: None,
    tmp_path: Path,
) -> None:
    """When $SCRATCH exists it is named as the default and nothing is recommended."""
    monkeypatch.setenv("SCRATCH", str(tmp_path))

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "the scratch variable $SCRATCH" in output
    assert "Recommended" not in output


def test_slurm_hints_list_associations_and_partitions(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    monkeypatch: pytest.MonkeyPatch,
    slurm: None,
) -> None:
    """Associations print with an empty partition shown as any, and `*` is stripped."""

    def query(args: t.Sequence[str]) -> list[str]:
        if args[0] == "sacctmgr":
            return ["m1234|regular", "m5678|"]
        if args[0] == "sinfo":
            return ["regular*", "debug"]
        return []

    monkeypatch.setattr("cstar.cli.init.query_slurm", query)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "m1234 regular" in output
    assert "m5678 (any partition)" in output
    assert "Partitions on this system: regular, debug" in output


def test_slurm_hints_list_accounts_as_the_scheduler_submits_them(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A scheduler that wants upper-case accounts lists them so."""
    use_context(monkeypatch, FakeUpperCaseSlurmContext)

    def query(args: t.Sequence[str]) -> list[str]:
        return ["tg-abc123|regular"] if args[0] == "sacctmgr" else []

    monkeypatch.setattr("cstar.cli.init.query_slurm", query)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "TG-ABC123 regular" in output
    assert "tg-abc123" not in output


def test_slurm_without_hints_prints_no_hint_lines(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    slurm: None,
) -> None:
    """When the queries return nothing the hint lines are omitted."""
    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Your SLURM associations" not in output
    assert "Partitions on this system" not in output


def test_query_slurm_returns_nothing_when_the_command_is_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A SLURM command that is not installed yields no lines."""
    monkeypatch.setattr("cstar.cli.init.shutil.which", lambda name: None)

    assert REAL_QUERY_SLURM(["sinfo", "-h"]) == []


def test_query_slurm_timeout_does_not_fail_the_command(
    run_init: Callable[..., Result],
    monkeypatch: pytest.MonkeyPatch,
    slurm: None,
) -> None:
    """A slow controller yields no hints, and `init` still succeeds."""

    def timeout(*args: t.Any, **kwargs: t.Any) -> t.NoReturn:
        raise subprocess.TimeoutExpired(cmd="x", timeout=1)

    monkeypatch.setattr("cstar.cli.init.shutil.which", lambda name: "/usr/bin/x")
    monkeypatch.setattr("cstar.cli.init.subprocess.run", timeout)

    assert REAL_QUERY_SLURM(["sinfo", "-h"]) == []

    # `safe_environment` replaced the module's `query_slurm`; put the real one back.
    monkeypatch.setattr("cstar.cli.init.query_slurm", REAL_QUERY_SLURM)
    result = run_init("--yes")

    assert result.exit_code == 0, result.output


def test_init_is_reserved_against_plugins() -> None:
    """A plugin named `init` is skipped; the core command keeps the name."""
    app = typer.Typer()
    eps = [FakeEntryPoint("init", loaded=typer.Typer())]
    with patch("cstar.cli.cli.entry_points", return_value=eps):
        attach_subcommands(app)

    assert "init" not in {g.name for g in app.registered_groups}
    assert "init" in [c.name for c in app.registered_commands]


def test_rewrite_keeps_lines_it_does_not_apply(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
) -> None:
    """A rewrite keeps every line this version will not apply, under its reason:
    a removed setting and a name from a newer version stay active, for the
    version that reads them; the rest, which no version reads from the file,
    are commented out.
    """
    path = isolate_user_config
    path.write_text(
        f"{ENV_CSTAR_LOG_LEVEL}=DEBUG\n"
        "CSTAR_ORCH_TRX_FREQ=1D\n"
        "CSTAR_FROM_A_NEWER_VERSION='a b'\n"
        f"{ENV_FF_DEVELOPER_MODE}=1\n"
        f"{ENV_CSTAR_RUNID}=abc\n"
        "SLURM_ACCOUNT=m1234\n"
        f"{ENV_CSTAR_SCHEDULER_ACCOUNT}\n"
    )

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    text = path.read_text()
    lines = text.splitlines()
    assert "CSTAR_ORCH_TRX_FREQ=1D" in lines
    assert REMOVED_SETTINGS["CSTAR_ORCH_TRX_FREQ"].guidance.split()[0] in text
    assert 'CSTAR_FROM_A_NEWER_VERSION="a b"' in lines
    assert "# CSTAR_FROM_A_NEWER_VERSION is not a setting C-Star" in text
    assert f"# {ENV_FF_DEVELOPER_MODE}=1" in lines
    assert f"# {ENV_CSTAR_RUNID}=abc" in lines
    assert "# SLURM_ACCOUNT=m1234" in lines
    assert f"# {ENV_CSTAR_SCHEDULER_ACCOUNT}" in lines
    assert read_user_config(path) == {ENV_CSTAR_LOG_LEVEL: "DEBUG"}


def test_rewrite_sets_apart_a_value_the_loader_skips(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
) -> None:
    """A setting whose value the loader skips (a log level that is not one) is
    kept apart under the loader's reason and not reported as set. It stays
    active, as another version may accept the value, and a rerun keeps it as is.
    """
    path = isolate_user_config
    path.write_text(
        f"{ENV_CSTAR_LOG_LEVEL}=loud\n{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n"
    )

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    text = path.read_text()
    lines = text.splitlines()
    reason = f"# {ENV_CSTAR_LOG_LEVEL}='loud' is not a log level"
    assert f"{ENV_CSTAR_LOG_LEVEL}=loud" in lines
    assert lines.index(f"{ENV_CSTAR_LOG_LEVEL}=loud") > next(
        i for i, line in enumerate(lines) if line.startswith(reason)
    )
    assert f"{ENV_CSTAR_LOG_LEVEL}=loud" not in result.output
    assert "(1 setting(s) set)" in result.output
    assert read_user_config(path) == {ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234"}
    assert run_init("--yes").exit_code == 0
    assert path.read_text() == text


def test_rewrite_carries_a_log_level_as_written(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
) -> None:
    """A log level in lower case, which the loader accepts, is carried as the file
    spells it.
    """
    path = isolate_user_config
    path.write_text(f"{ENV_CSTAR_LOG_LEVEL}=debug\n")

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert f"{ENV_CSTAR_LOG_LEVEL}=debug" in path.read_text().splitlines()
    assert read_user_config(path) == {ENV_CSTAR_LOG_LEVEL: "DEBUG"}


def test_rerun_keeps_lines_for_another_version_identically(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
) -> None:
    """A second rewrite of a file holding lines for another version leaves it
    byte for byte the same.
    """
    path = isolate_user_config
    path.write_text("CSTAR_ORCH_TRX_FREQ=1D\nCSTAR_FROM_A_NEWER_VERSION=1\n")
    assert run_init("--yes").exit_code == 0
    before = path.read_text()

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert path.read_text() == before


def test_answered_setting_replaces_its_line_without_a_value(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A setting named without ``=`` that the walkthrough then sets is written
    once, with its value, and not kept as an unapplied line as well.
    """
    path = isolate_user_config
    path.write_text(f"{ENV_CSTAR_DATA_HOME}\n")
    monkeypatch.setenv(ENV_CSTAR_DATA_HOME, "/data/runs")

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert read_user_config(path) == {ENV_CSTAR_DATA_HOME: "/data/runs"}
    assert f"# {ENV_CSTAR_DATA_HOME}\n" not in path.read_text()


def test_unreadable_file_stops_before_any_question(
    run_init: Callable[..., Result], isolate_user_config: Path
) -> None:
    """A file that cannot be read stops the walkthrough before it asks anything,
    and is not rewritten: that would lose what it holds.
    """
    path = isolate_user_config
    content = b"\xff\xfeCSTAR_LOG_LEVEL=DEBUG\n"
    path.write_bytes(content)

    result = run_init()

    assert result.exit_code == 1
    assert "cannot read" in result.stderr
    assert "Use C-Star's default locations?" not in result.output
    assert path.read_bytes() == content


# --- `--system-file` and a path given to the System prompt ---------------------

BUNDLED_SYSTEMS = BUNDLED_CATALOG_ROOT / SYSTEMS_DIR_NAME
SHELL_AND_KERNEL = "n\nn\n"
"""Answers to the shell function and Jupyter kernel questions."""


def write_system_file(
    directory: Path, name: str = "mycluster", bundled: str = "linux_x86_64"
) -> Path:
    """Write a valid system file named `name` (as `<name>.yaml`) from a bundled one."""
    text = (BUNDLED_SYSTEMS / f"{bundled}.yaml").read_text()
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{name}.yaml"
    path.write_text(text.replace(f"name: {bundled}", f"name: {name}"))
    return path


@pytest.fixture
def home(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, system_file_layers: None
) -> Path:
    """A home directory under the temporary one, so your own catalog is under it.

    Reads system files from the `CSTAR_CATALOG` the test sets, as C-Star does.
    """
    reload_system_files()
    path = tmp_path / "home"
    path.mkdir()
    monkeypatch.setenv("HOME", str(path))
    return path


@pytest.fixture
def user_catalog(home: Path) -> Path:
    """The default location of your own catalog."""
    return (home / "cstar" / "catalog").resolve()


@pytest.fixture
def detected(home: Path, monkeypatch: pytest.MonkeyPatch) -> Callable[[bool], None]:
    """Decide whether detection selects the system a file describes (it does not)."""

    def decide(value: bool) -> None:
        monkeypatch.setattr(init_module, "detection_would_select", lambda spec: value)

    decide(False)
    return decide


def test_a_file_already_in_your_catalog_is_not_copied(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    home: Path,
    detected: Callable[[bool], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = home / "mine"
    path = write_system_file(root / SYSTEMS_DIR_NAME)
    monkeypatch.setenv(ENV_CSTAR_CATALOG, str(root))
    detected(True)

    result = run_init("--yes", "--system-file", str(path))
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "System: mycluster (from " in output
    assert "scheduler: none" in output
    assert "is already in your catalog" in output
    assert sorted(p.name for p in (root / SYSTEMS_DIR_NAME).iterdir()) == [
        "mycluster.yaml"
    ]
    assert ENV_CSTAR_SYSTEM not in read_user_config(isolate_user_config)


def test_a_file_in_a_shared_layer_is_not_copied(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    home: Path,
    tmp_path: Path,
    detected: Callable[[bool], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    shared = tmp_path / "group"
    path = write_system_file(shared / SYSTEMS_DIR_NAME)
    monkeypatch.setenv(ENV_CSTAR_CATALOG, f"{home / 'mine'}{os.pathsep}{shared}")

    result = run_init("--yes", "--system-file", str(path))

    assert result.exit_code == 0, result.output
    assert "is already in the shared catalog" in flatten_cli_output(result.output)
    assert not (home / "mine").exists()


def test_a_shared_catalog_outside_the_stack_is_added_with_yes(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    """The root joins `CSTAR_CATALOG` after your own catalog, which stays first
    (a bare shared root would become the writable top layer).
    """
    shared = tmp_path / "group"
    path = write_system_file(shared / SYSTEMS_DIR_NAME)

    result = run_init("--yes", "--system-file", str(path))

    assert result.exit_code == 0, result.output
    config = read_user_config(isolate_user_config)
    assert config[ENV_CSTAR_CATALOG] == (
        f"{user_catalog}{os.pathsep}{shared.resolve()}"
    )
    assert not user_catalog.exists()


def test_declining_the_shared_catalog_copies_the_file(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    path = write_system_file(tmp_path / "group" / SYSTEMS_DIR_NAME)

    result = run_init("--system-file", str(path), input="y\nn\n" + SHELL_AND_KERNEL)
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "as a shared catalog? (No copies the file into your own catalog)" in output
    copy = user_catalog / SYSTEMS_DIR_NAME / "mycluster.yaml"
    assert copy.read_bytes() == path.read_bytes()
    assert ENV_CSTAR_CATALOG not in read_user_config(isolate_user_config)


def test_a_file_from_elsewhere_is_copied_into_your_catalog(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    path = write_system_file(tmp_path / "downloads")

    result = run_init("--yes", "--system-file", str(path))

    assert result.exit_code == 0, result.output
    assert "Copied the file to " in flatten_cli_output(result.output)
    target = user_catalog / SYSTEMS_DIR_NAME / "mycluster.yaml"
    assert target.read_bytes() == path.read_bytes()
    assert "mycluster" in system_stack().layers.files


def test_a_draft_named_otherwise_is_installed_under_its_system_name(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    path = write_system_file(tmp_path / "downloads")
    draft = path.with_name("draft.yaml")
    path.rename(draft)

    result = run_init("--yes", "--system-file", str(draft))

    assert result.exit_code == 0, result.output
    assert (user_catalog / SYSTEMS_DIR_NAME / "mycluster.yaml").is_file()


def test_the_catalog_changed_in_the_walkthrough_receives_the_file(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    """The placement follows the answer to the Locations section, not the
    environment as it was when the command started.
    """
    path = write_system_file(tmp_path / "downloads")
    chosen = tmp_path / "chosen"

    result = run_init(
        "--system-file", str(path), input=f"n\n\n\n{chosen}\n" + SHELL_AND_KERNEL
    )

    assert result.exit_code == 0, result.output
    assert (chosen / SYSTEMS_DIR_NAME / "mycluster.yaml").is_file()
    assert not user_catalog.exists()
    assert read_user_config(isolate_user_config)[ENV_CSTAR_CATALOG] == str(chosen)


def test_a_shared_root_is_added_to_the_catalog_typed_in_the_walkthrough(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    shared = tmp_path / "group"
    path = write_system_file(shared / SYSTEMS_DIR_NAME)
    mine = tmp_path / "mine"

    result = run_init(
        "--system-file",
        str(path),
        input=f"n\n\n\n{mine}\ny\n" + SHELL_AND_KERNEL,
    )

    assert result.exit_code == 0, result.output
    assert read_user_config(isolate_user_config)[ENV_CSTAR_CATALOG] == (
        f"{mine}{os.pathsep}{shared.resolve()}"
    )


def test_an_existing_different_file_is_kept_under_yes(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    path = write_system_file(tmp_path / "downloads")
    existing = write_system_file(user_catalog / SYSTEMS_DIR_NAME)
    existing.write_text(existing.read_text() + "\n# mine\n")

    result = run_init("--yes", "--system-file", str(path))

    assert result.exit_code == 0, result.output
    assert "Keeping " in flatten_cli_output(result.output)
    assert existing.read_text().endswith("# mine\n")


@pytest.mark.parametrize(("answer", "replaced"), [("y", True), ("n", False)])
def test_an_existing_different_file_is_replaced_only_when_asked(
    answer: str,
    replaced: bool,
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    path = write_system_file(tmp_path / "downloads")
    existing = write_system_file(user_catalog / SYSTEMS_DIR_NAME)
    existing.write_text(existing.read_text() + "\n# mine\n")

    result = run_init(
        "--system-file", str(path), input=f"y\n{answer}\n" + SHELL_AND_KERNEL
    )

    assert result.exit_code == 0, result.output
    assert (existing.read_bytes() == path.read_bytes()) is replaced


@pytest.mark.parametrize("selects", [True, False])
def test_the_system_is_set_only_where_detection_misses_it(
    selects: bool,
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
    detected: Callable[[bool], None],
) -> None:
    detected(selects)
    path = write_system_file(tmp_path / "downloads")

    result = run_init("--yes", "--system-file", str(path))
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    config = read_user_config(isolate_user_config)
    if selects:
        assert ENV_CSTAR_SYSTEM not in config
        assert "C-Star detects 'mycluster' on this machine" in output
    else:
        assert config[ENV_CSTAR_SYSTEM] == "mycluster"
        assert "C-Star does not detect 'mycluster' here" in output


def test_a_setting_that_names_another_system_is_removed_when_detection_selects(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
    detected: Callable[[bool], None],
) -> None:
    """A `CSTAR_SYSTEM` for another system would win over detection."""
    detected(True)
    isolate_user_config.write_text(f"{ENV_CSTAR_SYSTEM}=anvil\n")
    path = write_system_file(tmp_path / "downloads")

    result = run_init("--yes", "--system-file", str(path))

    assert result.exit_code == 0, result.output
    assert "would win over that: removing it from the file" in flatten_cli_output(
        result.output
    )
    assert ENV_CSTAR_SYSTEM not in read_user_config(isolate_user_config)


def test_an_exported_setting_for_another_system_is_reported(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
    detected: Callable[[bool], None],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    detected(True)
    monkeypatch.setenv(ENV_CSTAR_SYSTEM, "anvil")
    path = write_system_file(tmp_path / "downloads")

    result = run_init("--yes", "--system-file", str(path))

    assert result.exit_code == 0, result.output
    assert "exported in your shell too; remove that export line" in (
        flatten_cli_output(result.output)
    )


def test_a_slurm_file_drives_the_scheduler_prompts(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    """The file's requirements decide which settings are marked required, and its
    GPU nodes add the optional GPU prompts.
    """
    path = write_system_file(tmp_path / "downloads", bundled="anvil")

    result = run_init(
        "--system-file",
        str(path),
        input="m1234\n\n\n\n\nn\n\n\n\n" + SHELL_AND_KERNEL,
    )
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "scheduler: SLURM" in output
    assert "SLURM account (required on this system)" in output
    assert "SLURM queue or partition (required on this system)" in output
    assert "Queue for GPU jobs (optional; defaults to gpu)" in output
    assert read_user_config(isolate_user_config)[ENV_CSTAR_SCHEDULER_ACCOUNT] == "m1234"


def test_a_pbs_file_drives_the_pbs_scheduler_prompts(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    """A PBS system gets the account, queue and walltime prompts in PBS words, the
    queues its scheduler lists, and none of SLURM's hints.
    """
    path = write_system_file(tmp_path / "downloads", bundled="derecho")

    result = run_init(
        "--system-file",
        str(path),
        input="UABC0001\nmain\n\n\n\n\n\n" + SHELL_AND_KERNEL,
    )
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "scheduler: PBS" in output
    assert "Scheduler (PBS)" in output
    assert "Queues on this system: main, preempt, develop" in output
    assert "PBS project code (account)" in output
    assert "PBS queue" in output
    assert "Default walltime limit per job (HH:MM:SS)" in output
    assert "not supported" not in output
    assert "SLURM" not in output
    assert read_user_config(isolate_user_config)[ENV_CSTAR_SCHEDULER_ACCOUNT] == (
        "UABC0001"
    )
    assert read_user_config(isolate_user_config)[ENV_CSTAR_SCHEDULER_QUEUE] == "main"


def test_a_pbs_system_without_a_file_gets_the_pbs_section(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """`--yes` shows the PBS section without asking anything."""
    use_context(monkeypatch, registered_context("derecho"))

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Scheduler (PBS)" in output
    assert "Queues on this system:" in output
    assert "not supported" not in output


@pytest.mark.parametrize("kind", ["bad", "url", "missing"])
def test_a_refused_file_stops_before_any_question(
    kind: str,
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    bad = tmp_path / "bad.yaml"
    bad.write_text("name: [unterminated\n")
    argument = {
        "bad": str(bad),
        "url": "https://example.org/mycluster.yaml",
        "missing": str(tmp_path / "nope.yaml"),
    }[kind]

    result = run_init("--system-file", argument, input="y\n")

    assert result.exit_code == 1
    assert "is refused" in " ".join(result.output.split())
    assert "Locations" not in result.output
    assert not isolate_user_config.exists()
    assert not user_catalog.exists()


def test_the_system_section_accepts_the_path_of_a_system_file(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    path = write_system_file(tmp_path / "downloads")

    result = run_init(input=f"{path}\ny\n" + SHELL_AND_KERNEL)
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert f"write a system file (see {DOCS_DESCRIBE_CLUSTER_URL}) and give its" in (
        output
    )
    assert "Using mycluster (from " in output
    assert (user_catalog / SYSTEMS_DIR_NAME / "mycluster.yaml").is_file()
    assert read_user_config(isolate_user_config) == {ENV_CSTAR_SYSTEM: "mycluster"}


def test_the_system_section_asks_again_after_a_refused_file(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    path = write_system_file(tmp_path / "downloads")

    result = run_init(input=f"{tmp_path / 'nope.yaml'}\n{path}\ny\n" + SHELL_AND_KERNEL)
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "nope.yaml is refused" in output
    assert output.count(f"System ({ENV_CSTAR_SYSTEM}):") == 2
    assert (user_catalog / SYSTEMS_DIR_NAME / "mycluster.yaml").is_file()


def test_the_system_section_places_a_shared_file_like_the_option(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
    fallback: None,
    user_catalog: Path,
    tmp_path: Path,
) -> None:
    shared = tmp_path / "group"
    path = write_system_file(shared / SYSTEMS_DIR_NAME)

    result = run_init(input=f"{path}\ny\ny\n" + SHELL_AND_KERNEL)

    assert result.exit_code == 0, result.output
    assert read_user_config(isolate_user_config)[ENV_CSTAR_CATALOG] == (
        f"{user_catalog}{os.pathsep}{shared.resolve()}"
    )
    assert not user_catalog.exists()


def test_yes_without_an_agent_installs_no_skills(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    isolate_agent_home: Path,
) -> None:
    """With no agent folder, init names `cstar skill install`, writes nothing and
    creates neither `.agents` nor `.claude`.
    """
    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "No coding agent found; `cstar skill install` installs" in output
    assert "Agent skills: not installed (no agent found)" in output
    assert not (isolate_agent_home / ".agents").exists()
    assert not (isolate_agent_home / ".claude").exists()


def test_yes_with_claude_installs_skills_for_both_folders(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    isolate_agent_home: Path,
) -> None:
    """With `~/.claude` present, `--yes` links the skills into `~/.agents/skills`
    and `~/.claude/skills`.
    """
    (isolate_agent_home / ".claude").mkdir()

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Agent skills: 1 installed (" in output
    for home in (".agents", ".claude"):
        assert (isolate_agent_home / home / "skills" / SYSTEM_SKILL).is_symlink()


def test_yes_with_only_codex_installs_into_the_agents_folder(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    isolate_agent_home: Path,
) -> None:
    """With only `~/.codex` present, only `~/.agents/skills` is written."""
    (isolate_agent_home / ".codex").mkdir()

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert (isolate_agent_home / ".agents" / "skills" / SYSTEM_SKILL).is_symlink()
    assert not (isolate_agent_home / ".claude").exists()


def test_declining_the_skills_prompt_writes_nothing(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    isolate_agent_home: Path,
    laptop_data_home: None,
) -> None:
    """Answering no to the skills prompt, which follows the kernel prompt, skips it."""
    (isolate_agent_home / ".claude").mkdir()

    result = run_init(input="y\nn\nn\nn\n")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Install C-Star's skills for your coding agents?" in output
    assert "Agent skills: skipped" in output
    assert not (isolate_agent_home / ".agents").exists()
    assert not (isolate_agent_home / ".claude" / "skills").exists()


def test_a_real_folder_in_the_way_is_reported_and_init_still_succeeds(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    isolate_agent_home: Path,
) -> None:
    """A real folder at the skill's place is left alone, reported, and named in the
    summary, while the other folder is written.
    """
    blocker = isolate_agent_home / ".claude" / "skills" / SYSTEM_SKILL
    blocker.mkdir(parents=True)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Not installed:" in output
    assert "not all in" in output
    assert not blocker.is_symlink()
    assert (isolate_agent_home / ".agents" / "skills" / SYSTEM_SKILL).is_symlink()


def test_a_rerun_says_the_skills_are_already_linked(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    isolate_agent_home: Path,
) -> None:
    """A second `--yes` run reports the links as already current and succeeds."""
    (isolate_agent_home / ".claude").mkdir()
    run_init("--yes")

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "already linked to this C-Star" in output
    assert "Agent skills: 1 installed (" in output


def test_no_shipped_skill_offers_no_install(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    isolate_agent_home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With an agent present but no skill shipped, init asks nothing and writes
    nothing.
    """
    (isolate_agent_home / ".claude").mkdir()
    monkeypatch.setattr(init_module, "shipped_skills", list)

    result = run_init("--yes")
    output = flatten_cli_output(result.output)

    assert result.exit_code == 0, result.output
    assert "Install C-Star's skills" not in output
    assert "Agent skills: none shipped" in output
    assert not (isolate_agent_home / ".agents").exists()


def test_fallback_system_section_points_at_the_system_skill(
    run_init: Callable[..., Result],
    flatten_cli_output: Callable[[str], str],
    isolate_user_config: Path,
    fallback: None,
) -> None:
    """The System section of a fallback names the skill that writes a system file."""
    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    assert flatten_cli_output(SYSTEM_SKILL_HINT) in flatten_cli_output(result.output)


def test_rewrite_renames_an_old_setting_name(
    run_init: Callable[..., Result],
    isolate_user_config: Path,
    laptop_data_home: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify a file holding an old setting name is rewritten under the new name
    with its value, and the old line is gone.
    """
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    path = isolate_user_config
    path.write_text("CSTAR_SLURM_ACCOUNT=abc\n")

    result = run_init("--yes")

    assert result.exit_code == 0, result.output
    lines = path.read_text().splitlines()
    assert f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=abc" in lines
    assert not [line for line in lines if "CSTAR_SLURM_ACCOUNT=" in line]
