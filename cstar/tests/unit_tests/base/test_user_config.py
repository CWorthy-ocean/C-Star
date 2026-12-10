import logging
import os
from pathlib import Path

import pytest

import cstar
from cstar.base.env import (
    ENV_CSTAR_CONFIG_HOME,
    ENV_CSTAR_CONFIG_REPORTED,
    ENV_CSTAR_DATA_HOME,
    ENV_CSTAR_LOG_LEVEL,
    ENV_CSTAR_RUNID,
    REMOVED_SETTINGS,
    RENAMED_SETTINGS,
    canonical_user_config_value,
    capture_environment,
    discover_env_vars,
    get_env_item,
    load_user_config,
    parse_user_config,
    read_user_config,
    user_config_problems,
    with_renamed_settings,
)
from cstar.base.exceptions import CstarUserConfigError
from cstar.base.feature import ENV_FF_DEVELOPER_MODE
from cstar.execution.file_system import DirectoryManager
from cstar.orchestration.utils import (
    ENV_CSTAR_SCHEDULER_ACCOUNT,
    ENV_CSTAR_SCHEDULER_QUEUE,
)
from cstar.system.environment import LmodEnvSettings, SchedulerSettingsBase
from cstar.system.manager import CStarSystemManager


def test_missing_file_is_silent(isolate_user_config: Path) -> None:
    """Verify a missing configuration file loads as empty without complaint."""
    assert not isolate_user_config.exists()

    config = load_user_config()

    assert config.path == isolate_user_config
    assert not config.applied


def test_file_beats_default(
    isolate_user_config: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a setting only the file names is exported and takes effect."""
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    config = load_user_config()

    assert get_env_item(ENV_CSTAR_SCHEDULER_ACCOUNT).value == "m1234"
    assert os.environ[ENV_CSTAR_SCHEDULER_ACCOUNT] == "m1234"
    assert config.applied == {ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234"}


def test_env_beats_file(
    isolate_user_config: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify an exported value stands over the file and is not recorded as applied."""
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_ACCOUNT, "shell-acct")
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    config = load_user_config()

    assert os.environ[ENV_CSTAR_SCHEDULER_ACCOUNT] == "shell-acct"
    assert get_env_item(ENV_CSTAR_SCHEDULER_ACCOUNT).value == "shell-acct"
    assert ENV_CSTAR_SCHEDULER_ACCOUNT not in config.applied


def test_file_value_is_used_as_written_for_the_data_home(
    isolate_user_config: Path, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Verify a data home named by the file wins over the default factory and is
    resolved exactly, with no `cstar` subdirectory appended.
    """
    target = tmp_path / "from-file"
    monkeypatch.delenv(ENV_CSTAR_DATA_HOME, raising=False)
    isolate_user_config.write_text(f"{ENV_CSTAR_DATA_HOME}={target}\n")

    load_user_config()

    assert get_env_item(ENV_CSTAR_DATA_HOME).value == str(target)
    assert DirectoryManager.data_home() == target.resolve()


def test_unnamed_data_home_keeps_its_default(
    isolate_user_config: Path, mock_xdg_dirs: dict[str, Path]
) -> None:
    """Verify a file that does not name the data home leaves it to the
    environment the fixtures provide.
    """
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    config = load_user_config()

    assert ENV_CSTAR_DATA_HOME not in config.applied
    assert get_env_item(ENV_CSTAR_DATA_HOME).value == str(
        mock_xdg_dirs[ENV_CSTAR_DATA_HOME]
    )


def test_values_are_expanded(
    isolate_user_config: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify `~` and `$VAR` / `${VAR}` references in values are expanded."""
    monkeypatch.setenv("MYVAR", "/my/var")
    isolate_user_config.write_text(
        f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=~/x\n"
        f"{ENV_CSTAR_DATA_HOME}=$MYVAR/y\n"
        f"{ENV_CSTAR_SCHEDULER_QUEUE}=${{MYVAR}}/z\n"
    )

    values = read_user_config(isolate_user_config)

    assert values[ENV_CSTAR_SCHEDULER_ACCOUNT] == str(Path.home() / "x")
    assert values[ENV_CSTAR_DATA_HOME] == "/my/var/y"
    assert values[ENV_CSTAR_SCHEDULER_QUEUE] == "/my/var/z"


def test_log_level_is_stored_in_upper_case(isolate_user_config: Path) -> None:
    """Verify a log level in any case is read as its upper-case name."""
    isolate_user_config.write_text(f"{ENV_CSTAR_LOG_LEVEL}=debug\n")

    config, skipped = parse_user_config(isolate_user_config)

    assert config == {ENV_CSTAR_LOG_LEVEL: "DEBUG"}
    assert not skipped


def test_unknown_log_level_is_skipped_with_the_reason(
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify a value that is not a log level is skipped like a bad name: one
    stderr line giving the reason, and the setting is left to its default.
    """
    monkeypatch.delenv(ENV_CSTAR_LOG_LEVEL, raising=False)
    isolate_user_config.write_text(f"{ENV_CSTAR_LOG_LEVEL}=loud\n")

    values, skipped = parse_user_config(isolate_user_config)

    reason = (
        f"{ENV_CSTAR_LOG_LEVEL}='loud' is not a log level; "
        "use one of TRACE, DEBUG, INFO, WARNING, ERROR, CRITICAL"
    )
    assert not values
    assert skipped == {ENV_CSTAR_LOG_LEVEL: reason}

    config = load_user_config()

    assert (
        capsys.readouterr().err
        == f"Ignoring a line in {isolate_user_config}: {reason}\n"
    )
    assert not config.applied
    assert ENV_CSTAR_LOG_LEVEL not in os.environ


def test_canonical_value_leaves_other_settings_alone() -> None:
    """Verify only a setting with a fixed set of spellings is rewritten."""
    assert canonical_user_config_value(ENV_CSTAR_SCHEDULER_ACCOUNT, "m1234") == "m1234"
    assert canonical_user_config_value(ENV_CSTAR_LOG_LEVEL, " warning ") == "WARNING"


def test_key_without_a_value_is_empty(isolate_user_config: Path) -> None:
    """Verify a key written without a value yields an empty string."""
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=\n")

    assert read_user_config(isolate_user_config) == {ENV_CSTAR_SCHEDULER_ACCOUNT: ""}


def test_bad_keys_are_skipped_with_one_line_each(
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify every key the file may not set is skipped with one stderr line
    naming the file, and the file's other settings still apply.
    """
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    removed = next(iter(REMOVED_SETTINGS))
    bad = [
        "CSTAR_NOT_A_SETTING",
        ENV_FF_DEVELOPER_MODE,
        ENV_CSTAR_CONFIG_HOME,
        ENV_CSTAR_RUNID,
        removed,
    ]
    isolate_user_config.write_text(
        "\n".join([f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234", *(f"{n}=1" for n in bad)])
    )

    config = load_user_config()

    lines = capsys.readouterr().err.splitlines()
    assert len(lines) == len(bad)
    for name, line in zip(bad, lines, strict=True):
        assert line.startswith(f"Ignoring a line in {isolate_user_config}: {name} ")
    assert list(config.skipped) == bad
    assert config.applied == {ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234"}
    assert os.environ[ENV_CSTAR_SCHEDULER_ACCOUNT] == "m1234"


def test_removed_setting_is_skipped_with_its_guidance(
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify a file written with a setting this version removed (as one written
    by an older C-Star is) loads, skipping it with one line that quotes the
    registry's guidance.
    """
    name = "CSTAR_ORCH_TRX_FREQ"
    monkeypatch.delenv(name, raising=False)
    isolate_user_config.write_text(f"{name}=1D\n")

    config = load_user_config()

    err = capsys.readouterr().err
    assert err == (
        f"Ignoring a line in {isolate_user_config}: {name} has no effect; "
        f"{REMOVED_SETTINGS[name].guidance}\n"
    )
    assert name not in os.environ
    assert config.applied == {}


def test_newer_versions_setting_is_skipped_as_unknown(
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify a file naming a setting from a newer C-Star loads, skipping it with
    one line saying this version does not know it, and applying the rest.
    """
    name = "CSTAR_FROM_A_NEWER_VERSION"
    monkeypatch.delenv(name, raising=False)
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    isolate_user_config.write_text(f"{name}=1\n{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    config = load_user_config()

    err = capsys.readouterr().err
    assert err == (
        f"Ignoring a line in {isolate_user_config}: {name} is not a setting "
        f"C-Star {cstar.__version__} knows\n"
    )
    assert name not in os.environ
    assert config.applied == {ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234"}


def test_other_names_are_not_c_star_settings() -> None:
    """Verify a name without the C-Star prefix is reported as not a setting at all,
    with no version: no version of C-Star reads it.
    """
    assert user_config_problems(["SLURM_ACCOUNT"]) == [
        "SLURM_ACCOUNT is not a C-Star setting"
    ]


def test_skipped_lines_are_reported_once_per_process_tree(
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Verify the loader reports skipped lines once and marks the file reported,
    so a step subprocess that inherits the marker and reads the same file stays
    quiet, while one reading another file reports it.
    """
    isolate_user_config.write_text("CSTAR_FROM_A_NEWER_VERSION=1\n")

    load_user_config()
    load_user_config()
    assert len(capsys.readouterr().err.splitlines()) == 1
    assert os.environ[ENV_CSTAR_CONFIG_REPORTED] == str(isolate_user_config)

    # a subprocess: a fresh cache, the parent's environment
    load_user_config.cache_clear()
    config = load_user_config()
    assert capsys.readouterr().err == ""
    assert list(config.skipped) == ["CSTAR_FROM_A_NEWER_VERSION"]

    monkeypatch.setenv(ENV_CSTAR_CONFIG_REPORTED, "/another/config.env")
    load_user_config.cache_clear()
    load_user_config()
    assert "CSTAR_FROM_A_NEWER_VERSION" in capsys.readouterr().err


def test_a_clean_file_sets_no_report_marker(isolate_user_config: Path) -> None:
    """Verify a file with nothing to skip leaves the report marker unset."""
    isolate_user_config.write_text(f"{ENV_CSTAR_LOG_LEVEL}=INFO\n")

    load_user_config()

    assert ENV_CSTAR_CONFIG_REPORTED not in os.environ


def test_good_key_has_no_problems() -> None:
    """Verify a registered, persistable setting passes validation."""
    assert user_config_problems([ENV_CSTAR_SCHEDULER_ACCOUNT]) == []


def test_load_is_once_per_process(
    isolate_user_config: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a second load returns the same object, does not re-read a changed
    file, and does not re-export a setting removed from the environment.
    """
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    first = load_user_config()
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=other\n")
    # not monkeypatch.delenv: it would record the loader's export as the original
    # value and put it back after the fixture's `patch.dict` restored the environment
    del os.environ[ENV_CSTAR_SCHEDULER_ACCOUNT]
    second = load_user_config()

    assert second is first
    assert second.applied == {ENV_CSTAR_SCHEDULER_ACCOUNT: "m1234"}
    assert ENV_CSTAR_SCHEDULER_ACCOUNT not in os.environ


def test_capture_environment_includes_config_settings(
    isolate_user_config: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a setting the file supplied is captured for a run record."""
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    load_user_config()

    assert capture_environment()[ENV_CSTAR_SCHEDULER_ACCOUNT] == "m1234"


def test_system_manager_loads_the_file(
    isolate_user_config: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify constructing a system manager exports the configuration file."""
    monkeypatch.setenv(LmodEnvSettings.variable("SYSHOST"), "")
    monkeypatch.setenv(LmodEnvSettings.variable("SYSTEM_NAME"), "Perlmutter")
    monkeypatch.delenv(ENV_CSTAR_SCHEDULER_ACCOUNT, raising=False)
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}=m1234\n")

    CStarSystemManager()

    assert os.environ[ENV_CSTAR_SCHEDULER_ACCOUNT] == "m1234"


def test_bare_name_without_equals_is_skipped(isolate_user_config: Path) -> None:
    """Verify a name written with no ``=`` is skipped rather than exported empty."""
    isolate_user_config.write_text(f"{ENV_CSTAR_SCHEDULER_ACCOUNT}\n")

    values, skipped = parse_user_config(isolate_user_config)

    assert values == {}
    assert "has no value" in skipped[ENV_CSTAR_SCHEDULER_ACCOUNT]


def test_unreadable_file_is_reported_cleanly(isolate_user_config: Path) -> None:
    """Verify a file that cannot be decoded raises the configuration error
    naming the file, not a raw decoding error.
    """
    isolate_user_config.write_bytes(b"\xff\xfe" + b"CSTAR_LOG_LEVEL=DEBUG\n")

    with pytest.raises(CstarUserConfigError, match="cannot be read"):
        read_user_config(isolate_user_config)


OLD = "CSTAR_SLURM_ACCOUNT"
"""A renamed setting, by its old name."""
NEW = ENV_CSTAR_SCHEDULER_ACCOUNT
"""The same setting, by its new name."""


@pytest.fixture
def renamed_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    """Start with neither spelling of the account setting exported."""
    for name in (OLD, NEW):
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)


def _deprecations(caplog: pytest.LogCaptureFixture) -> list[str]:
    return [r.getMessage() for r in caplog.records if "deprecated" in r.getMessage()]


def test_renamed_settings_name_registered_settings() -> None:
    """Verify every new name is a registered setting and no old name is."""
    registry = discover_env_vars()

    assert RENAMED_SETTINGS.keys() == {
        "CSTAR_SLURM_ACCOUNT",
        "CSTAR_SLURM_QUEUE",
        "CSTAR_SLURM_MAX_WALLTIME",
        "CSTAR_SLURM_GPU_ACCOUNT",
        "CSTAR_SLURM_GPU_QUEUE",
    }
    assert set(RENAMED_SETTINGS.values()) <= registry.keys()
    assert not RENAMED_SETTINGS.keys() & registry.keys()


@pytest.mark.usefixtures("renamed_unset")
def test_exported_old_name_is_read_as_the_new_name(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify an exported old name sets the new one, once, with a deprecation, and
    the setting readers see it.
    """
    monkeypatch.setenv(OLD, "m1234")
    monkeypatch.setenv(ENV_CSTAR_SCHEDULER_QUEUE, "regular")

    with caplog.at_level(logging.WARNING):
        load_user_config()

    assert os.environ[NEW] == "m1234"
    assert get_env_item(NEW).value == "m1234"
    assert SchedulerSettingsBase().SCHEDULER_ACCOUNT == "m1234"
    (message,) = _deprecations(caplog)
    assert NEW in message
    assert "0.23.0" in message


@pytest.mark.usefixtures("renamed_unset")
def test_exported_new_name_beats_an_exported_old_one(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify with both names exported and different, the new value is kept and
    the old name is reported.
    """
    monkeypatch.setenv(OLD, "old")
    monkeypatch.setenv(NEW, "new")

    with caplog.at_level(logging.WARNING):
        load_user_config()

    assert os.environ[NEW] == "new"
    assert len(_deprecations(caplog)) == 1


@pytest.mark.usefixtures("renamed_unset")
def test_both_names_exported_with_one_value_say_nothing(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify both names with one value, as a step subprocess inherits them, log
    nothing.
    """
    monkeypatch.setenv(OLD, "same")
    monkeypatch.setenv(NEW, "same")

    with caplog.at_level(logging.WARNING):
        load_user_config()

    assert not _deprecations(caplog)


@pytest.mark.usefixtures("renamed_unset")
def test_old_name_in_the_file_is_applied_as_the_new_name(
    isolate_user_config: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify a file's old name is applied as the new name, with a deprecation."""
    isolate_user_config.write_text(f"{OLD}=m1234\n")

    with caplog.at_level(logging.WARNING):
        config = load_user_config()

    assert os.environ[NEW] == "m1234"
    assert OLD not in os.environ
    assert config.applied == {NEW: "m1234"}
    assert not config.skipped
    assert len(_deprecations(caplog)) == 1


@pytest.mark.usefixtures("renamed_unset")
def test_exported_names_beat_the_files_old_name_and_new_name(
    isolate_user_config: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify an exported new name beats the file's old name, and an exported old
    name beats the file's new name, without a warning for the file's line.
    """
    isolate_user_config.write_text(f"{OLD}=file\n")
    monkeypatch.setenv(NEW, "shell")
    with caplog.at_level(logging.WARNING):
        load_user_config()
    assert os.environ[NEW] == "shell"
    assert not _deprecations(caplog)

    monkeypatch.delenv(NEW)
    load_user_config.cache_clear()
    isolate_user_config.write_text(f"{NEW}=file\n")
    monkeypatch.setenv(OLD, "shell-old")
    with caplog.at_level(logging.WARNING):
        load_user_config()
    assert os.environ[NEW] == "shell-old"


@pytest.mark.usefixtures("renamed_unset")
def test_new_name_in_the_file_beats_its_old_name(isolate_user_config: Path) -> None:
    """Verify a file that sets both names gives the new value and skips the old
    line with its reason.
    """
    isolate_user_config.write_text(f"{OLD}=old\n{NEW}=new\n")

    values, skipped = parse_user_config(isolate_user_config)

    assert values == {NEW: "new"}
    assert skipped == {OLD: f"{OLD} was renamed {NEW}, which this file also sets"}


def test_old_name_is_read_when_the_new_name_has_no_value(
    isolate_user_config: Path,
) -> None:
    """Verify a new name written without ``=`` does not hide its old name's value."""
    isolate_user_config.write_text(f"{OLD}=old\n{NEW}\n")

    values, _ = parse_user_config(isolate_user_config)

    assert values == {NEW: "old"}
    assert with_renamed_settings({OLD: "old", NEW: None}) == {NEW: "old"}


def test_a_renamed_setting_is_refused_by_its_old_name() -> None:
    """Verify the old name is a problem that names the new one."""
    assert user_config_problems([OLD]) == [f"{OLD} was renamed {NEW}; use that name"]


def test_with_renamed_settings_translates_old_names() -> None:
    """Verify old names become new ones, a present new name wins, and others stay."""
    environment = {
        "CSTAR_SLURM_ACCOUNT": "old",
        "CSTAR_SCHEDULER_ACCOUNT": "new",
        "CSTAR_SLURM_QUEUE": "q",
        "CSTAR_LOG_LEVEL": "TRACE",
    }

    assert with_renamed_settings(environment) == {
        "CSTAR_SCHEDULER_ACCOUNT": "new",
        "CSTAR_SCHEDULER_QUEUE": "q",
        "CSTAR_LOG_LEVEL": "TRACE",
    }
