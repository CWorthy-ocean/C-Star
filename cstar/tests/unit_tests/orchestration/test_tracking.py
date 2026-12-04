import asyncio
import errno
import fcntl
import logging
import os
import sys
import threading
import time
import typing as t
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from unittest import mock
from uuid import uuid4

import pytest
import yaml

from cstar.base.env import ENV_CSTAR_PROJECT_HOME, ENV_CSTAR_STATE_HOME
from cstar.base.exceptions import CstarError, CstarExpectationFailed
from cstar.base.utils import slugify
from cstar.execution.file_system import (
    DirectoryManager,
    LockTimeoutError,
    StateDirectoryManager,
)
from cstar.orchestration.manifest import (
    RUN_MANIFEST_NAME,
    Attempt,
    RunManifest,
    StepEntry,
    StepRecord,
    WorkplanIdentity,
    read_run_manifest,
    write_run_manifest,
    write_step_record,
)
from cstar.orchestration.models import (
    LEGACY_TRANSFORMED_NAME_SUFFIX,
    BlueprintIdentity,
    Step,
    Workplan,
)
from cstar.orchestration.orchestration import (
    LiveStep,
    LiveWorkplan,
    ProcessHandle,
    Status,
)
from cstar.orchestration.serialization import deserialize, serialize
from cstar.orchestration.state import StateRepository
from cstar.orchestration.tracking import (
    KEY_RUN_UUID,
    UNKNOWN_SIZE,
    Access,
    TrackingRepository,
    WorkplanRun,
    _replacing,
    _resolved,
    measure_step_sizes,
    not_own_reason,
    read_run_record,
    require_relaunchable,
    require_writable,
)
from cstar.system.migration import CstarSchemaTooNewError
from cstar.tests.unit_tests.orchestration.manifest_runs import (
    track_old_root_run,
    write_identity,
)

if t.TYPE_CHECKING:
    from cstar.orchestration.index import RunRecord


@pytest.mark.asyncio
async def test_tracking_create(tmp_path: Path) -> None:
    """Verify that run-tracking writes to the expected location.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    """
    state_dir = tmp_path / "state"
    output_path = tmp_path / "output"
    run_id = "test-tracking-create-run-id"

    repo = TrackingRepository()
    wp_run = WorkplanRun(
        output_path=output_path,
        run_id=run_id,
    )

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        latest_dir = repo.latest_dir
        history_dir = repo.history_dir
        latest_link = repo.latest_path(run_id)

        persisted_to = await repo.put_workplan_run(wp_run)

    # confirm the record is persisted
    assert persisted_to.exists()

    # confirm the history path is returned (not the path to the latest use of the run-id)
    assert "latest" not in persisted_to.as_posix()

    # confirm latest and history are not overlapping
    assert latest_dir.as_posix() != history_dir.as_posix()

    # confirm the `put` operation saves to both the latest and run-tracking history
    found_files = list(latest_dir.rglob("*.yaml"))
    assert found_files

    # the latest record is a link into the history, relative so the state
    # directory can be relocated as a unit
    assert latest_link.is_symlink()
    assert not latest_link.readlink().is_absolute()
    assert latest_link.resolve() == persisted_to.resolve()

    found_files = list(history_dir.rglob("*.yaml"))
    assert found_files


@pytest.mark.parametrize(
    "run_id",
    [
        "",
        " ",
        "\t \n",
    ],
)
@pytest.mark.asyncio
async def test_tracking_retrieve_no_runid(run_id: str) -> None:
    """Verify that run-tracking reports an invalid run-id.

    Parameters
    ----------
    run_id : str
        Parameterized "bad values" for the run-id that should result in exceptions.
    """
    repo = TrackingRepository()

    with pytest.raises(ValueError, match="run-id was not provided"):
        await repo.get_workplan_run(run_id=run_id)


@pytest.mark.asyncio
async def test_tracking_retrieve(tmp_path: Path) -> None:
    """Verify that run-tracking retrieves a persisted record and deserializes it
    as expected.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    """
    output_path = tmp_path / "output"
    run_id = "test-tracking-retrieve-run-id"
    recorded_at = datetime.now(tz=UTC)
    captured_env = {"foo": "foo-value"}

    wp_run = WorkplanRun(
        output_path=output_path,
        run_id=run_id,
        recorded_at=recorded_at,
        environment=captured_env,
    )

    repo = TrackingRepository()
    _ = await repo.put_workplan_run(wp_run)

    # use public API to retrieve using "latest" record (by passing only run_id)
    latest = await repo.get_workplan_run(run_id=run_id)
    assert latest
    assert latest.__dict__ == wp_run.__dict__  # confirm same stored values

    # use public API to retrieve using "history" record (by passing run_id & run_date)
    history = await repo.get_workplan_run(run_id=run_id, run_date=wp_run.recorded_at)
    assert history
    assert history.__dict__ == wp_run.__dict__  # confirm same stored values

    assert history.output_path == output_path
    assert history.run_id == run_id
    assert history.recorded_at == recorded_at
    assert history.environment == captured_env


@pytest.mark.asyncio
async def test_tracking_retrieve_variant(
    tmp_path: Path,
) -> None:
    """Verify that run-tracking retrieves a persisted record from the `history`
    if start date is supplied and from `latest` if start date is not supplied.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    # single_step_workplan: Workplan
    #     Fixture returning a simple workplan
    """
    state_dir = tmp_path / "state"
    output_path = tmp_path / "output"
    run_id = "test-tracking-retrieve-run-id"

    repo = TrackingRepository()
    wp_run = WorkplanRun(
        output_path=output_path,
        run_id=run_id,
    )

    # manually serialize so i have access to a known, working path for mocks
    mock_doc_path = tmp_path / repo._runfile_name(datetime.now())  # type: ignore
    assert serialize(mock_doc_path, wp_run)

    with (
        mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}),
        mock.patch.object(repo, "history_path", return_value=mock_doc_path) as hp_fn,
        mock.patch.object(repo, "latest_path", return_value=mock_doc_path) as lp_fn,
    ):
        latest = await repo.get_workplan_run(wp_run.run_id, None)
        assert latest

        # confirm the latest search was used
        lp_fn.assert_called()
        hp_fn.assert_not_called()

        history = await repo.get_workplan_run(wp_run.run_id, wp_run.recorded_at)
        assert history

        # confirm the history search was used
        hp_fn.assert_called_once()


@pytest.mark.usefixtures("read_yaml_intercept")
@pytest.mark.asyncio
async def test_default_run_id(
    wp_templates_dir: Path,
) -> None:
    """Verify the default run id matches the workplan safe name.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    wp_templates_dir : Path
        Fixture returning the path to the directory containing workplan template files
    """
    wp_path = wp_templates_dir / "workplan.yaml"

    # load the sample workplan from disk to verify the default name provenance
    wp = deserialize(wp_path, Workplan)

    # generate the default run id from the source path
    run_id = WorkplanRun.get_default_run_id(wp_path.as_posix())

    # verify it matches the supplied workplan; a valid name is its own slug
    assert run_id == slugify(wp.name)
    assert run_id == wp.name


@pytest.mark.usefixtures("read_yaml_intercept")
def test_default_run_id_rejects_non_slug_name(
    tmp_path: Path,
    wp_templates_dir: Path,
) -> None:
    """Verify a workplan whose name is not a slug yields no default run id and
    the error names the slug to use.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    wp_templates_dir : Path
        Fixture returning the path to the directory containing workplan template files
    """
    content = (wp_templates_dir / "workplan.yaml").read_text()
    wp_path = tmp_path / "workplan.yaml"
    wp_path.write_text(
        content.replace("name: sample-workplan", "name: Sample Workplan")
    )

    with pytest.raises(ValueError, match="use 'sample-workplan'"):
        WorkplanRun.get_default_run_id(wp_path.as_posix())


@pytest.mark.parametrize(
    "persisted",
    ["sample-workplan", f"Sample Workplan{LEGACY_TRANSFORMED_NAME_SUFFIX}"],
)
def test_default_run_id_of_a_transformed_workplan(
    tmp_path: Path,
    fake_blueprint_path: Path,
    persisted: str,
) -> None:
    """Verify the transformed workplan a run persists, which a plain `Workplan`
    rejects for its step `working_dir`, yields the run-id of that run, also
    under the name an earlier release gave it.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    fake_blueprint_path : Path
        A path to a file that meets minimum expectations (it exists).
    persisted : str
        The name as written into the transformed workplan
    """
    step = LiveStep.from_step(
        Step(name="a", application="hello_world", blueprint=fake_blueprint_path)
    )
    trx_path = tmp_path / "workplan_transformed.yaml"
    live = LiveWorkplan(name="sample-workplan", description="d", steps=[step])
    assert serialize(trx_path, live), "serializing live workplan failed in test"
    document = yaml.safe_load(trx_path.read_text()) | {"name": persisted}
    trx_path.write_text(yaml.safe_dump(document))

    assert WorkplanRun.get_default_run_id(trx_path.as_posix()) == "sample-workplan"


def test_default_run_id_of_a_transformed_workplan_in_a_run_directory(
    fake_blueprint_path: Path,
) -> None:
    """Verify a transformed workplan inside a run directory yields that run's
    id, which an explicit `--run-id` may have set to something other than the
    workplan name.

    Parameters
    ----------
    fake_blueprint_path : Path
        A path to a file that meets minimum expectations (it exists).
    """
    step = LiveStep.from_step(
        Step(name="a", application="hello_world", blueprint=fake_blueprint_path)
    )
    run_dir = StateDirectoryManager.data_dir("custom-id")
    run_dir.mkdir(parents=True)
    trx_path = run_dir / "workplan_transformed.yaml"
    live = LiveWorkplan(name="sample-workplan", description="d", steps=[step])
    assert serialize(trx_path, live), "serializing live workplan failed in test"

    assert WorkplanRun.get_default_run_id(trx_path.as_posix()) == "custom-id"


@pytest.mark.usefixtures("read_yaml_intercept")
@pytest.mark.asyncio
async def test_default_run_id_remote(
    remote_workplan_uri: str,
) -> None:
    """Verify the default run id matches the workplan safe name when
    the workplan is a remote resource.

    Parameters
    ----------
    remote_workplan_uri : str
        A fixture returning a known URI to a sample workplan
    """
    expected_name = "sample-workplan"

    # generate the default run id from the source URI
    run_id = WorkplanRun.get_default_run_id(remote_workplan_uri)

    # verify it matches the supplied workplan
    assert run_id == slugify(expected_name)


@pytest.mark.parametrize("num_runs", [1, 2, 4, 8])
@pytest.mark.asyncio
async def test_tracking_list_latest_run_id(tmp_path: Path, num_runs: int) -> None:
    """Verify that using the `list_latest_runs` filter finds the
    expected set of persisted records.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    """
    state_dir = tmp_path / "state"
    output_path = tmp_path / "output"
    base_run_id = "test-tracking-list-latest-run-id"
    captured_env = {"foo": "foo-value"}

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        repo = TrackingRepository()

        # insert some runs to test filtering...
        run_ids: list[str] = []

        for i in range(num_runs):
            current_run_id = f"{base_run_id}-{i}"
            run_ids.append(current_run_id)

            _ = await repo.put_workplan_run(
                WorkplanRun(
                    output_path=output_path,
                    run_id=current_run_id,
                    environment=captured_env,
                )
            )

        # confirm per-run-id retrieval meets expectations
        for run_id in set(run_ids):
            wp_runs = await repo.list_latest_runs(run_id)

            # confirm each unique run-id returns a list
            assert wp_runs

            # confirm only the desired, exact run is returned
            assert len(wp_runs) == 1

        # confirm that a non-exact search finds all the expected things
        base_matches = await repo.list_latest_runs(base_run_id)

        # more than one run should be found when using base-run-id as filter
        assert len(base_matches) == num_runs


@pytest.mark.parametrize(
    ("num_runs", "num_unique"), [(2, 1), (2, 2), (2, 3), (3, 3), (4, 2)]
)
@pytest.mark.asyncio
async def test_tracking_list_history_run_id(
    tmp_path: Path, num_runs: int, num_unique: int
) -> None:
    """Verify that using the `list_history_runs` filter finds the
    expected set of persisted records when a run-id is re-used.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    num_runs : int
        The number of runs to insert for a given run id
    num_unique : int
        The number of unique run ids to generate
    """
    state_dir = tmp_path / "state"
    output_path = tmp_path / "output"
    base_run_id = "test-tracking-list-history-run-id"
    captured_env = {"foo": "foo-value"}

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        repo = TrackingRepository()
        coros = []

        # insert some run-ids that won't conform to the search and should be omitted
        for _ in range(3):
            coros.append(
                repo.put_workplan_run(
                    WorkplanRun(
                        output_path=output_path,
                        run_id=str(uuid4()),
                        environment=captured_env,
                    )
                )
            )

        await asyncio.gather(*coros)
        target_run_ids = [f"{base_run_id}-{i}" for i in range(num_unique)]

        # NOTE: this is NOT thread-safe and assumes a single user env
        for current_run_id in target_run_ids:
            # insert some runs to test filtering...
            for _ in range(num_runs):
                await repo.put_workplan_run(
                    WorkplanRun(
                        output_path=output_path,
                        run_id=current_run_id,
                        environment=captured_env,
                    )
                )

        # run a new loop to ensure multiple unique IDs have been inserted
        # and a bug can present itself
        for current_run_id in target_run_ids:
            # confirm that re-using a run-id does not increase the number of "latest" runs
            wp_runs = await repo.list_latest_runs(current_run_id)

            # confirm that the run-id was re-used
            assert len(wp_runs) == 1

        # confirm that a search finds all the individual runs
        base_matches = await repo.list_history_runs(base_run_id)

        # confirm 2 separate run-ids had the same number of runs inserted.
        assert len(base_matches) == num_unique * num_runs


@pytest.mark.parametrize(
    ("num_runs", "all_history", "exp_num_paths"),
    [
        (1, True, 1),
        (1, False, 1),
        (2, True, 2),
        (2, False, 1),
        (4, True, 4),
        (4, False, 1),
    ],
)
@pytest.mark.asyncio
async def test_tracking_get_run_paths(
    tmp_path: Path,
    num_runs: int,
    all_history: bool,
    exp_num_paths: int,
) -> None:
    """Verify that using the `get_run_paths` method locates
    all directories for the specified run-id

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    num_runs : int
        The number of runs to insert for a given run id
    all_history : bool
        Pass `True` to test retrieval of all historical run paths.
    """
    output_path = tmp_path / "output"
    run_id = "test-get-run-paths-run-id"
    captured_env = {"foo": "foo-value"}

    repo = TrackingRepository()
    expected_paths = [repo.latest_path(run_id=run_id)]  # type: ignore

    # insert some runs that re-use the same run-id
    record_times = [datetime(2020, 1, 1 + i, tzinfo=UTC) for i in range(num_runs)]
    inserts = [
        repo.put_workplan_run(
            WorkplanRun(
                output_path=output_path,
                run_id=run_id,
                environment=captured_env,
                recorded_at=recorded_at,
            )
        )
        for recorded_at in record_times
    ]
    run_paths = await asyncio.gather(*inserts)
    expected_paths.extend(run_paths)

    # retrieve the list of run paths
    actual_paths = repo.list_runtracking_paths(run_id, all_history)

    # confirm the latest symlink is included
    actual_latest = repo.latest_path(run_id)

    # confirm the results are de-duped to only the history paths
    latest_paths = [p for p in actual_paths if "latest" in str(p)]
    assert len(latest_paths) == 0
    assert actual_latest not in set(actual_paths)

    # get the history paths
    history = set(p for p in actual_paths if "history" in str(p))

    assert len(history) == exp_num_paths


def test_replacing_stages_each_writer_under_a_name_of_its_own(tmp_path: Path) -> None:
    """Verify two writers replacing one record at once never share a staging
    file, as they could where the run lock does not keep other processes out.
    """
    target = tmp_path / "history" / "record.yaml"

    with _replacing(target) as first, _replacing(target) as second:
        assert first != second
        assert first.name.startswith(".")
        assert second.name.startswith(".")
        first.write_text("first")
        second.write_text("second")

    # the inner writer renamed its own file into place, then the outer its own
    assert target.read_text() == "first"
    assert sorted(p.name for p in target.parent.iterdir()) == ["record.yaml"]


@pytest.mark.parametrize("all_history", [True, False])
def test_tracking_get_run_paths_skips_a_half_staged_record(
    tmp_path: Path, all_history: bool
) -> None:
    """Verify a staging file a crashed writer left beside a run's history is
    neither listed nor taken as the newest record.
    """
    run_id = "half-staged"
    repo = TrackingRepository()
    persisted = repo.put_workplan_run_sync(_record(run_id, tmp_path / "output"))
    leftover = persisted.with_name(f".{persisted.name}.tmp")
    leftover.write_text("partial")

    assert repo.list_runtracking_paths(run_id, all_history) == (persisted.resolve(),)


@pytest.mark.parametrize("record_gone", [False, True])
def test_tracking_removal_paths_put_the_latest_link_first(
    tmp_path: Path, record_gone: bool
) -> None:
    """Verify the removal paths are the latest link, the history directory and
    the lock, in that order, and the link is found even when it dangles.
    """
    run_id = "to-remove"
    repo = TrackingRepository()
    persisted = repo.put_workplan_run_sync(_record(run_id, tmp_path / "output"))
    if record_gone:
        persisted.unlink()

    assert repo.removal_paths(run_id) == [
        repo.latest_path(run_id),
        repo.run_history_dir(run_id),
        repo._get_lock_path(run_id),
    ]


def test_tracking_removal_paths_leave_the_lock_of_an_unrecorded_run() -> None:
    """Verify the lock a read creates for an unknown run-id is not, by itself,
    something to remove.
    """
    repo = TrackingRepository()

    assert repo.get_workplan_run_sync("never-recorded") is None
    assert repo._get_lock_path("never-recorded").exists()
    assert repo.removal_paths("never-recorded") == []


@pytest.mark.asyncio
async def test_tracking_retrieve_mixed_case_runid(tmp_path: Path) -> None:
    """Verify a mixed-case run-id query resolves to the slugified run record.

    Run records are persisted with slugified (lowercase) run-ids; the lookup
    must normalize the same way so `cstar run status MYRUN` finds the
    record created for `myrun`.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    """
    wp_run = WorkplanRun(
        output_path=tmp_path / "output",
        run_id="mixed-case-run-id",
    )

    repo = TrackingRepository()
    _ = await repo.put_workplan_run(wp_run)

    found = await repo.get_workplan_run(run_id="MIXED-Case-Run-ID")
    assert found
    assert found.run_id == "mixed-case-run-id"

    found_sync = repo.get_workplan_run_sync(run_id="MIXED-Case-Run-ID")
    assert found_sync
    assert found_sync.run_id == "mixed-case-run-id"


def _make_workplan_run(tmp_path: Path, run_id: str, **overrides) -> WorkplanRun:
    """Build a minimal `WorkplanRun` for use in tests.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory used to build placeholder paths.
    run_id : str
        The run-id to assign to the record.
    """
    defaults: dict = {
        "output_path": tmp_path / "output",
        "run_id": run_id,
    }
    defaults.update(overrides)
    return WorkplanRun(**defaults)


def test_workplanrun_size_mb_unknown_when_empty(tmp_path: Path) -> None:
    """Verify `size_mb` reports `UNKNOWN_SIZE` when no steps have been measured."""
    run = _make_workplan_run(tmp_path, "size-mb-empty")

    assert run.size_mb == UNKNOWN_SIZE


def test_workplanrun_size_mb_sums_step_sizes(tmp_path: Path) -> None:
    """Verify `size_mb` sums all recorded per-step sizes."""
    run = _make_workplan_run(
        tmp_path, "size-mb-sum", step_sizes={"step-a": 3, "step-b": 5}
    )

    assert run.size_mb == 8


@pytest.mark.asyncio
async def test_measure_step_sizes_stores_successes_and_skips_failures(
    tmp_path: Path,
) -> None:
    """Verify successful measurements are stored, failures leave prior values
    untouched, and `size_measured_at` is set once measurement is attempted.
    """
    run = _make_workplan_run(
        tmp_path, "measure-step-sizes", step_sizes={"stale-step": 99}
    )
    step_dirs = {
        "step-a": tmp_path / "step-a",
        "step-b": tmp_path / "step-b",
        "stale-step": tmp_path / "stale-step",
    }

    async def fake_step_disk_usage(step_root: Path) -> int:
        return UNKNOWN_SIZE if step_root.name != "step-a" else 7

    with mock.patch(
        "cstar.orchestration.tracking.step_disk_usage",
        side_effect=fake_step_disk_usage,
    ):
        measured = await measure_step_sizes(run, step_dirs, asyncio.Semaphore(2))

    assert measured == {"step-a": 7}
    assert run.step_sizes["step-a"] == 7
    assert "step-b" not in run.step_sizes
    # a failed re-measurement leaves the previously recorded value intact
    assert run.step_sizes["stale-step"] == 99
    assert run.size_measured_at is not None


@pytest.mark.asyncio
async def test_measure_step_sizes_no_steps_leaves_measured_at_unset(
    tmp_path: Path,
) -> None:
    """Verify that measuring an empty set of steps does not set `size_measured_at`."""
    run = _make_workplan_run(tmp_path, "measure-step-sizes-empty")

    await measure_step_sizes(run, {}, asyncio.Semaphore(2))

    assert run.size_measured_at is None
    assert run.step_sizes == {}


@pytest.mark.asyncio
async def test_tracking_list_latest_runs_skips_corrupt_record(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a corrupt run record is skipped, with exactly one collapsed warning.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    caplog : pytest.LogCaptureFixture
        Fixture used to capture log output
    """
    state_dir = tmp_path / "state"

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        repo = TrackingRepository()

        good_run = _make_workplan_run(tmp_path, "good-run")
        await repo.put_workplan_run(good_run)

        corrupt_path = repo.latest_dir / "corrupt-run.yaml"
        corrupt_path.write_text("{}\n")

        with caplog.at_level(logging.WARNING):
            runs = await repo.list_latest_runs()

    assert [r.run_id for r in runs] == ["good-run"]

    warnings = [rec for rec in caplog.records if rec.levelname == "WARNING"]
    assert len(warnings) == 1
    assert "corrupt-run.yaml" in warnings[0].message
    assert "1 run record(s)" in warnings[0].message


def _restamp(path: Path, version: str | None) -> None:
    """Rewrite the `schema_version` of a persisted record; `None` removes it."""
    doc = yaml.safe_load(path.read_text())
    doc.pop("schema_version", None)
    if version is not None:
        doc["schema_version"] = version
    path.write_text(yaml.safe_dump(doc))


def test_workplanrun_record_states_its_version(tmp_path: Path) -> None:
    """Verify a persisted record carries the current record version."""
    repo = TrackingRepository()
    path = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "versioned"))

    doc = yaml.safe_load(path.read_text())

    assert doc["schema_version"] == WorkplanRun.model_fields["schema_version"].default


@pytest.mark.parametrize("version", [None, "1.0.0", "1.1.0"])
def test_read_run_record_reads_older_records(
    tmp_path: Path, version: str | None
) -> None:
    """Verify a record without a version (cstar 0.17.0 or earlier) and one of
    an older or the current version load.
    """
    repo = TrackingRepository()
    path = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "older"))
    _restamp(path, version)

    assert read_run_record(path).run_id == "older"
    assert repo.get_workplan_run_sync("older") is not None


@pytest.mark.parametrize("content", ["", "just text\n", "- a\n- b\n"])
def test_read_run_record_rejects_a_record_that_is_not_a_mapping(
    tmp_path: Path, content: str
) -> None:
    """Verify an empty or non-mapping record is a `ValueError`, as an invalid
    record is, so callers report it rather than crash.
    """
    path = tmp_path / "record.yaml"
    path.write_text(content)

    with pytest.raises(ValueError, match="not a mapping"):
        read_run_record(path)


def _add_key(path: Path, key: str) -> None:
    """Add a key to a persisted record, as a newer release's schema would."""
    doc = yaml.safe_load(path.read_text())
    doc[key] = True
    path.write_text(yaml.safe_dump(doc))


def test_tracking_get_reads_a_newer_record_without_new_keys(tmp_path: Path) -> None:
    """Verify a record a newer minor release wrote that holds nothing this build
    does not know loads and keeps its version, and is written back at it.
    """
    repo = TrackingRepository()
    path = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "newer"))
    _restamp(path, "1.12.0")

    run = repo.get_workplan_run_sync("newer")

    assert run is not None
    assert run.schema_version == "1.12.0"
    assert run.unknown_keys == ()
    assert read_run_record(path).run_id == "newer"
    updated = repo.update_workplan_run_sync("newer", lambda r: None)
    assert updated is not None
    written = yaml.safe_load(repo.latest_path("newer").read_text())
    assert written["schema_version"] == "1.12.0"


def test_tracking_get_reads_a_newer_record_with_a_new_key_but_will_not_write_it(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a tolerant get of a record that holds a key a newer release wrote
    loads it with the key ignored and a warning, while a plain (strict) get,
    strict reads, a repeat write of it, and an update of it are refused naming
    the key.
    """
    repo = TrackingRepository()
    path = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "newer"))
    _restamp(path, "1.2.0")
    _add_key(path, "a_key_from_the_future")
    before = path.read_bytes()

    with pytest.raises(CstarSchemaTooNewError, match="sets a_key_from_the_future"):
        repo.get_workplan_run_sync("newer")
    with caplog.at_level(logging.WARNING):
        run = repo.get_workplan_run_sync("newer", tolerant=True)

    assert run is not None
    assert run.unknown_keys == ("a_key_from_the_future",)
    assert any("a_key_from_the_future" in r.getMessage() for r in caplog.records)
    with pytest.raises(CstarSchemaTooNewError, match="sets a_key_from_the_future"):
        read_run_record(path)
    with pytest.raises(CstarSchemaTooNewError, match="to write this file"):
        repo.put_workplan_run_sync(run)
    with pytest.raises(CstarSchemaTooNewError, match="Upgrade cstar-ocean") as caught:
        repo.update_workplan_run_sync("newer", lambda r: None)
    assert str(repo.latest_path("newer")) in str(caught.value)
    assert path.read_bytes() == before


def test_read_run_record_tolerant_ignores_a_new_key(tmp_path: Path) -> None:
    """Verify `read_run_record` is strict by default and loads a record whose only
    problem is an unknown key when asked to be tolerant.
    """
    repo = TrackingRepository()
    path = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "newer"))
    _restamp(path, "1.2.0")
    _add_key(path, "a_key_from_the_future")

    with pytest.raises(CstarSchemaTooNewError) as caught:
        read_run_record(path)
    run = read_run_record(path, tolerant=True)

    assert caught.value.unknown == ("a_key_from_the_future",)
    assert str(path) in str(caught.value)
    assert run.run_id == "newer"
    assert run.unknown_keys == ("a_key_from_the_future",)


def test_tracking_get_refuses_a_newer_major_record(tmp_path: Path) -> None:
    """Verify reading one record a newer major release wrote raises the upgrade
    error, naming the record, rather than returning nothing, even when the
    reader is tolerant.
    """
    repo = TrackingRepository()
    path = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "newer"))
    _restamp(path, "2.0.0")

    with pytest.raises(CstarSchemaTooNewError, match="Upgrade cstar-ocean") as caught:
        repo.get_workplan_run_sync("newer")
    with pytest.raises(CstarSchemaTooNewError):
        read_run_record(path, tolerant=True)

    # the record is read through its "latest" link
    assert str(repo.latest_path("newer")) in str(caught.value)


@pytest.mark.asyncio
async def test_tracking_list_latest_runs_reports_a_newer_record(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify a record a newer release wrote is left out of a listing with one
    warning that names it and the upgrade, and is not also counted as corrupt.
    """
    repo = TrackingRepository()
    await repo.put_workplan_run(_make_workplan_run(tmp_path, "good-run"))
    newer = await repo.put_workplan_run(_make_workplan_run(tmp_path, "newer-run"))
    _restamp(newer, "2.0.0")

    with caplog.at_level(logging.WARNING):
        runs = await repo.list_latest_runs()
        runs_sync = repo.list_latest_runs_sync()

    assert [r.run_id for r in runs] == ["good-run"]
    assert [r.run_id for r in runs_sync] == ["good-run"]
    warnings = [
        rec.getMessage() for rec in caplog.records if rec.levelname == "WARNING"
    ]
    assert len(warnings) == 2  # one per listing
    for message in warnings:
        assert "run record" in message
        assert "newer-run" in message
        assert "Upgrade cstar-ocean" in message


@pytest.mark.asyncio
async def test_tracking_bound_caps_concurrency(tmp_path: Path) -> None:
    """Verify that `bound(limit)` caps the number of concurrent reads performed
    by `list_latest_runs`.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    """
    limit = 2
    lock = threading.Lock()
    state = {"in_flight": 0, "peak": 0}

    def fake_try_deserialize(path, klass, mode=None):
        with lock:
            state["in_flight"] += 1
            state["peak"] = max(state["peak"], state["in_flight"])
        time.sleep(0.05)
        with lock:
            state["in_flight"] -= 1

    state_dir = tmp_path / "state"

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        async with TrackingRepository.bound(limit) as repo:
            for i in range(6):
                (repo.latest_dir / f"run-{i}.yaml").touch()

            with mock.patch(
                "cstar.orchestration.serialization.try_deserialize",
                side_effect=fake_try_deserialize,
            ):
                await repo.list_latest_runs()

    assert state["peak"] <= limit


async def _update_one_run_concurrently(tmp_path: Path, run_id: str) -> WorkplanRun:
    """Persist a run, update it from eight concurrent tasks and read it back.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    run_id : str
        The run-id of the record to update

    Returns
    -------
    WorkplanRun
        The record as persisted once every update is done.
    """
    state_dir = tmp_path / "state"

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        repo = TrackingRepository()
        run = _make_workplan_run(tmp_path, run_id)
        await repo.put_workplan_run(run)

        def _add(name: str, size: int) -> t.Callable[[WorkplanRun], None]:
            def _mutate(latest: WorkplanRun) -> None:
                latest.record_step_sizes({name: size})
                latest.sentinels.add(tmp_path / f"{name}.sentinel")

            return _mutate

        await asyncio.gather(
            *(repo.update_workplan_run(run_id, _add(f"step-{i}", i)) for i in range(8))
        )

        persisted = await repo.get_workplan_run(run_id)

    assert persisted is not None
    return persisted


@pytest.mark.asyncio
async def test_tracking_update_workplan_run_is_atomic_under_concurrency(
    tmp_path: Path,
) -> None:
    """Verify concurrent updates to one run each land, instead of the last
    writer discarding the others' changes.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    """
    persisted = await _update_one_run_concurrently(tmp_path, "atomic-update")

    assert persisted.step_sizes == {f"step-{i}": i for i in range(8)}
    assert len(persisted.sentinels) == 8


@pytest.mark.asyncio
async def test_tracking_update_workplan_run_is_atomic_without_flock(
    tmp_path: Path, flock_unsupported: mock.Mock
) -> None:
    """Verify concurrent updates to one run each land where `flock` is refused,
    the threads of this process taking turns on their own.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    flock_unsupported : mock.Mock
        The refused `flock`
    """
    persisted = await _update_one_run_concurrently(tmp_path, "atomic-no-flock")

    assert flock_unsupported.called
    assert persisted.step_sizes == {f"step-{i}": i for i in range(8)}
    assert len(persisted.sentinels) == 8


def test_tracking_round_trips_a_record_where_flock_is_unsupported(
    tmp_path: Path, flock_unsupported: mock.Mock
) -> None:
    """Verify a run record is written, read, updated and listed where the file
    system refuses `flock`, as a Perlmutter compute node's does.
    """
    repo = TrackingRepository()
    run = _make_workplan_run(tmp_path, "no-flock-run")

    persisted = repo.put_workplan_run_sync(run)
    found = repo.get_workplan_run_sync("no-flock-run")
    updated = repo.update_workplan_run_sync(
        "no-flock-run", lambda latest: latest.record_step_sizes({"step": 3})
    )
    reread = repo.get_workplan_run_sync("no-flock-run")
    paths = repo.list_runtracking_paths("no-flock-run", all_history=True)

    assert flock_unsupported.called
    assert found is not None
    assert found.run_id == "no-flock-run"
    assert updated is not None
    assert updated.step_sizes == {"step": 3}
    assert reread is not None
    assert reread.step_sizes == {"step": 3}
    assert persisted.resolve() in paths


@contextmanager
def _held_run_lock(repo: TrackingRepository, run_id: str) -> t.Iterator[None]:
    """Hold a run's lock as another process would: through a file of its own."""
    with repo._get_lock_path(run_id).open("a") as lock_file:
        fcntl.flock(lock_file, fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(lock_file, fcntl.LOCK_UN)


def test_tracking_readers_go_ahead_without_a_run_lock_another_process_keeps(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Verify reading a run record or listing a run's paths waits
    `RUN_LOCK_TIMEOUT` for the run lock and then reads without it, with a
    warning, rather than failing.
    """
    repo = TrackingRepository()
    persisted = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "readable"))
    monkeypatch.setattr("cstar.orchestration.tracking.RUN_LOCK_TIMEOUT", 0.1)
    caplog.set_level(logging.WARNING, logger="cstar.orchestration.tracking")

    with _held_run_lock(repo, "readable"):
        found = repo.get_workplan_run_sync("readable")
        history_paths = repo.list_runtracking_paths("readable", all_history=True)

    assert found is not None
    assert found.run_id == "readable"
    assert persisted.resolve() in history_paths
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
    assert all("reading the record of run 'readable' without it" in w for w in warnings)


def test_tracking_writers_give_up_on_a_run_lock_another_process_keeps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Verify a writer waits `RUN_LOCK_TIMEOUT` for the run lock and then raises
    `LockTimeoutError`, leaving the record as it was, while readers are not held up.
    """
    repo = TrackingRepository()
    run = _make_workplan_run(tmp_path, "locked-run")
    repo.put_workplan_run_sync(run)
    monkeypatch.setattr("cstar.orchestration.tracking.RUN_LOCK_TIMEOUT", 0.1)
    history = repo.run_history_dir("locked-run")
    records_before = sorted(path.name for path in history.iterdir())
    mutate = mock.Mock()

    with _held_run_lock(repo, "locked-run"):
        with pytest.raises(LockTimeoutError):
            repo.update_workplan_run_sync("locked-run", mutate)
        with pytest.raises(LockTimeoutError):
            repo.put_workplan_run_sync(run)
        read_while_held = repo.get_workplan_run_sync("locked-run")

    mutate.assert_not_called()
    assert sorted(path.name for path in history.iterdir()) == records_before
    assert read_while_held is not None
    assert read_while_held.run_id == "locked-run"

    # the refusals left nothing locked: the writers go through once it is free
    assert repo.update_workplan_run_sync("locked-run", mutate) is not None
    mutate.assert_called_once()


def test_tracking_latest_record_stays_readable_while_rewritten(
    tmp_path: Path,
) -> None:
    """Verify a reader never finds a run's latest record missing or half-written
    while other threads repoint and rewrite it.

    Readers that take no lock (`stat` of the link, the listings) used to catch
    the gap between unlinking the old link and creating the new one, and the
    in-place rewrite of the history record it points at; a lookup under the run
    lock must never miss the record.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs
    """
    state_dir = tmp_path / "state"
    run_id = "rewritten-run"
    rounds = 200

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        repo = TrackingRepository()
        first = _make_workplan_run(tmp_path, run_id)
        repo.put_workplan_run_sync(first)
        latest = repo.latest_path(run_id)
        writer_errors: list[BaseException] = []

        def _put(offset: int) -> None:
            try:
                for i in range(rounds):
                    moment = first.recorded_at.replace(microsecond=offset + i)
                    repo.put_workplan_run_sync(
                        first.model_copy(update={"recorded_at": moment})
                    )
            except BaseException as ex:
                writer_errors.append(ex)

        def _update() -> None:
            def _size(run: WorkplanRun) -> None:
                run.record_step_sizes({"s": len(run.step_sizes) + 1})

            try:
                for _ in range(rounds):
                    repo.update_workplan_run_sync(run_id, _size)
            except BaseException as ex:
                writer_errors.append(ex)

        writers = [
            threading.Thread(target=_put, args=(1,)),
            threading.Thread(target=_put, args=(1 + rounds,)),
            threading.Thread(target=_update),
        ]
        for writer in writers:
            writer.start()

        link_errors: list[OSError] = []
        # older macOS kernels can answer a stat that races a rename with EINVAL;
        # only a missing link is the gap this test guards against
        tolerated = 0
        failed_reads: list[BaseException | None] = []
        short_listings = 0
        try:
            for _ in range(10 * rounds):
                if not any(writer.is_alive() for writer in writers):
                    break
                try:
                    os.lstat(latest)
                except OSError as ex:
                    if sys.platform == "darwin" and ex.errno == errno.EINVAL:
                        tolerated += 1
                    else:
                        link_errors.append(ex)
                try:
                    if repo.get_workplan_run_sync(run_id) is None:
                        failed_reads.append(None)
                except Exception as ex:
                    failed_reads.append(ex)
                if len(repo.list_latest_runs_sync()) != 1:
                    short_listings += 1
        finally:
            for writer in writers:
                writer.join()

    outcome = {
        "writer_errors": writer_errors,
        "link_errors": link_errors,
        "failed_reads": failed_reads,
        "short_listings": short_listings,
    }
    assert outcome == {
        "writer_errors": [],
        "link_errors": [],
        "failed_reads": [],
        "short_listings": 0,
    }, f"{outcome} (tolerated EINVAL: {tolerated})"


@pytest.mark.asyncio
async def test_tracking_update_workplan_run_unknown_run_returns_none(
    tmp_path: Path,
) -> None:
    """Verify updating a run-id with no record returns `None` without writing."""
    state_dir = tmp_path / "state"

    with mock.patch.dict(os.environ, {ENV_CSTAR_STATE_HOME: state_dir.as_posix()}):
        repo = TrackingRepository()
        result = await repo.update_workplan_run("never-ran", lambda r: None)

    assert result is None


def _record(run_id: str, output_path: Path) -> WorkplanRun:
    """Build a record of the run in `output_path`."""
    return WorkplanRun(output_path=output_path, run_id=run_id)


@pytest.mark.asyncio
async def test_tracking_follows_a_run_whose_directory_moved(tmp_path: Path) -> None:
    """Verify a record naming a run directory that is gone is followed to the
    directory the current data home keeps for the run-id, wherever the record is read.
    """
    run_id = "moved-run"
    recorded = tmp_path / "old-data" / "workplan_runs" / run_id
    current = StateDirectoryManager.data_dir(run_id)
    _write_manifest(current, run_id, workplan_path=tmp_path / "workplan.yaml")
    (current / "workplan_transformed.yaml").touch()
    repo = TrackingRepository()
    await repo.put_workplan_run(_record(run_id, recorded))

    found = await repo.get_workplan_run(run_id)
    listed = await repo.list_latest_runs()

    assert found is not None
    assert found.output_path == current
    assert found.trx_workplan_path == current / "workplan_transformed.yaml"
    assert found.workplan_path == tmp_path / "workplan.yaml"
    assert [r.output_path for r in listed] == [current]

    # an update persists the followed paths
    updated = await repo.update_workplan_run(run_id, lambda run: None)
    assert updated is not None
    assert deserialize(repo.latest_path(run_id), WorkplanRun).output_path == current


@pytest.mark.asyncio
async def test_tracking_keeps_a_run_whose_directory_exists(tmp_path: Path) -> None:
    """Verify a record naming an existing run directory is left alone, even when the
    current data home also holds a directory for the run-id.
    """
    run_id = "kept-run"
    recorded = tmp_path / "other-data" / "workplan_runs" / run_id
    _write_manifest(recorded, run_id, workplan_path=tmp_path / "workplan.yaml")
    (recorded / "workplan_transformed.yaml").touch()
    StateDirectoryManager.data_dir(run_id).mkdir(parents=True)
    repo = TrackingRepository()
    await repo.put_workplan_run(_record(run_id, recorded))

    found = await repo.get_workplan_run(run_id)

    assert found is not None
    assert found.output_path == recorded
    assert found.trx_workplan_path == recorded / "workplan_transformed.yaml"


@pytest.mark.asyncio
async def test_tracking_keeps_a_run_it_cannot_inspect(tmp_path: Path) -> None:
    """Verify a record whose directories cannot be probed is returned as recorded,
    rather than failing the read.
    """
    run_id = "unreadable-run"
    recorded = tmp_path / "old-data" / "workplan_runs" / run_id
    StateDirectoryManager.data_dir(run_id).mkdir(parents=True)
    repo = TrackingRepository()
    await repo.put_workplan_run(_record(run_id, recorded))

    real_exists = Path.exists

    def exists(self: Path, **kwargs: t.Any) -> bool:
        """Deny only the recorded run directory, as a permission error would."""
        if self == recorded:
            raise PermissionError("denied")
        return real_exists(self, **kwargs)

    with mock.patch.object(Path, "exists", exists):
        found = await repo.get_workplan_run(run_id)
        listed = await repo.list_latest_runs()

    assert found is not None
    assert found.output_path == recorded
    assert [r.output_path for r in listed] == [recorded]


@pytest.mark.asyncio
async def test_tracking_lists_runs_following_them_off_the_event_loop(
    tmp_path: Path,
) -> None:
    """Verify listing records follows moved runs in the worker threads that read them."""
    run_id = "listed-run"
    StateDirectoryManager.data_dir(run_id).mkdir(parents=True)
    repo = TrackingRepository()
    await repo.put_workplan_run(
        _record(run_id, tmp_path / "old-data" / "workplan_runs" / run_id)
    )
    threads: list[threading.Thread] = []
    reanchored = WorkplanRun.reanchored

    def spy(self: WorkplanRun) -> WorkplanRun:
        threads.append(threading.current_thread())
        return reanchored(self)

    with mock.patch.object(WorkplanRun, "reanchored", spy):
        listed = await repo.list_latest_runs()

    assert [r.output_path for r in listed] == [StateDirectoryManager.data_dir(run_id)]
    assert threads
    assert threading.main_thread() not in threads


MANIFEST_START = datetime(2026, 10, 15, 12, 0, tzinfo=UTC)
"""The start of the attempt `_write_manifest` records."""


def _write_manifest(
    root: Path, run_id: str, *, workplan_path: Path | str | None = None
) -> RunManifest:
    """Write the manifest of a one-step run into `root`.

    The run is named `run_id`, started at `MANIFEST_START`, and made from the
    workplan at `workplan_path` when one is given.
    """
    manifest = RunManifest(
        run_id=run_id,
        name=run_id,
        kind="workplan",
        created_at=MANIFEST_START,
        attempts=[Attempt(start_at=MANIFEST_START)],
        workplan=(
            WorkplanIdentity(name=run_id, content_hash="", path=str(workplan_path))
            if workplan_path is not None
            else None
        ),
        steps=[
            StepEntry(name="one", application="hello_world", working_dir="tasks/one")
        ],
    )
    root.mkdir(parents=True, exist_ok=True)
    write_run_manifest(root, manifest)
    return manifest


def test_workplanrun_uuid_is_the_cached_one(tmp_path: Path) -> None:
    """Verify the uuid the run was stamped with is used without reading the manifest."""
    manifest = _write_manifest(tmp_path / "output", "uuid-cached")
    stamped = str(uuid4())
    run = _make_workplan_run(tmp_path, "uuid-cached", metadata={KEY_RUN_UUID: stamped})

    with mock.patch("cstar.orchestration.tracking.read_run_manifest") as read:
        assert run.uuid == stamped

    read.assert_not_called()
    assert stamped != manifest.id


def test_workplanrun_uuid_falls_back_to_the_manifest(tmp_path: Path) -> None:
    """Verify a run recorded before the uuid was stamped takes it from its manifest."""
    manifest = _write_manifest(tmp_path / "output", "uuid-fallback")
    run = _make_workplan_run(tmp_path, "uuid-fallback")

    assert KEY_RUN_UUID not in run.metadata
    assert run.uuid == manifest.id


def test_workplanrun_uuid_is_empty_without_a_readable_manifest(
    tmp_path: Path,
) -> None:
    """Verify a run with no manifest, or one that cannot be read, has no uuid."""
    run = _make_workplan_run(tmp_path, "uuid-none")
    assert run.uuid == ""

    (tmp_path / "output").mkdir()
    (tmp_path / "output" / "cstar-run.yaml").write_text("run_id: [unclosed\n")
    assert run.uuid == ""


def test_workplanrun_step_status_reads_the_sentinel(tmp_path: Path) -> None:
    """Verify a step's status is the one its sentinel holds, and empty without one."""
    run = _make_workplan_run(tmp_path, "step-status")
    path = StateRepository.sentinel_path("Spin Up", run_id="step-status")
    path.parent.mkdir(parents=True, exist_ok=True)
    handle = ProcessHandle(
        pid="1", name="Spin Up", run_id="step-status", status=Status.Done
    )
    assert serialize(path, handle)

    assert run.step_status("Spin Up") == "Done"
    assert run.step_status("no-such-step") == ""
    assert run.step_status("") == ""


def test_workplanrun_is_a_run_record(tmp_path: Path) -> None:
    """Verify (for the type checker, too) that tracking records are run records."""
    record: RunRecord = _make_workplan_run(tmp_path, "is-a-record")

    assert record.run_id == "is-a-record"


def _step_record(outcome: str = "completed") -> StepRecord:
    """A record of the step `_write_manifest` names, with the given outcome."""
    return StepRecord(
        step="one",
        application="hello_world",
        blueprint=BlueprintIdentity(
            kind="Blueprint", application="hello_world", name="bp", content_hash="abc"
        ),
        outcome=outcome,
        finished_at=datetime(2026, 10, 15, 12, 0, tzinfo=UTC),
    )


def test_workplanrun_is_not_attached_by_default(tmp_path: Path) -> None:
    """Verify a record that says nothing is one this machine scheduled, and owned."""
    run = _make_workplan_run(tmp_path, "scheduled-here")

    assert not run.attached
    assert run.access is Access.owned


@pytest.mark.parametrize("attached", [True, False])
def test_workplanrun_attached_is_the_flag_set(tmp_path: Path, attached: bool) -> None:
    """Verify the `attached` field is the flag the record was made with."""
    run = _make_workplan_run(tmp_path, "flagged", attached=attached)

    assert run.attached is attached


@pytest.mark.parametrize("access", list(Access))
def test_workplanrun_access_is_the_value_recorded(
    tmp_path: Path, access: Access
) -> None:
    """Verify the access a record holds is the one it reads back."""
    run = _make_workplan_run(tmp_path, "accessed", access=access)

    assert run.access is access


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "spelling",
    [
        pytest.param({"access": "rw"}, id="typed"),
        pytest.param({"metadata": {"access": "rw"}}, id="legacy-metadata"),
    ],
)
async def test_workplanrun_unknown_access_is_read_as_read_only(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, spelling: dict
) -> None:
    """Verify a record whose access this release does not know loads as read-only
    with a warning, refuses writes, and stays in the listing.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs.
    caplog : pytest.LogCaptureFixture
        Captures the warning.
    spelling : dict
        The record fields that carry the unknown access, typed or legacy.
    """
    repo = TrackingRepository()
    await repo.put_workplan_run(_make_workplan_run(tmp_path, "even-access"))
    odd = repo.latest_dir / "odd-access.yaml"
    odd.write_text(
        yaml.safe_dump(
            {"output_path": str(tmp_path), "run_id": "odd-access", **spelling}
        )
    )

    with caplog.at_level(logging.WARNING):
        loaded = deserialize(odd, WorkplanRun)

    assert loaded.access is Access.read_only
    assert "records an access this release does not know" in caplog.text
    assert "'odd-access'" in caplog.text
    assert "'rw'" in caplog.text
    with pytest.raises(CstarError, match="'odd-access' is attached read-only"):
        require_writable(loaded, action="gather")
    listed = await repo.list_latest_runs()

    assert sorted(r.run_id for r in listed) == ["even-access", "odd-access"]
    assert {r.run_id: r.access for r in listed}["odd-access"] is Access.read_only


def test_workplanrun_known_access_is_read_without_a_warning(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Verify a record whose access is one of the known values warns of nothing.

    Parameters
    ----------
    tmp_path : Path
        Temporary directory for test outputs.
    caplog : pytest.LogCaptureFixture
        Captures any warning.
    """
    with caplog.at_level(logging.WARNING):
        run = _make_workplan_run(tmp_path, "known-access", access="read-only")

    assert run.access is Access.read_only
    assert "does not know" not in caplog.text


def test_workplanrun_keeps_attachment_through_the_repository(tmp_path: Path) -> None:
    """Verify the typed fields ride through persistence and `reanchored`."""
    run = _make_workplan_run(
        tmp_path,
        "persisted",
        output_path=tmp_path,
        attached=True,
        access=Access.read_only,
    )
    repo = TrackingRepository()
    repo.put_workplan_run_sync(run)

    found = repo.get_workplan_run_sync("persisted")

    assert found is not None
    assert found.reanchored().attached
    assert found.reanchored().access is Access.read_only
    assert found.metadata == {}


def test_workplanrun_defaults_are_not_written(tmp_path: Path) -> None:
    """Verify an owned, scheduled-here record writes neither `attached` nor `access`,
    and an attached read-only one writes them as fields rather than metadata.
    """
    repo = TrackingRepository()
    plain = repo.put_workplan_run_sync(_make_workplan_run(tmp_path, "plain"))
    flagged = repo.put_workplan_run_sync(
        _make_workplan_run(tmp_path, "flagged", attached=True, access=Access.read_only)
    )

    plain_doc = yaml.safe_load(plain.read_text())
    flagged_doc = yaml.safe_load(flagged.read_text())

    assert "attached" not in plain_doc
    assert "access" not in plain_doc
    assert "legacy" not in plain_doc
    assert "legacy" not in flagged_doc
    assert flagged_doc["attached"] is True
    assert flagged_doc["access"] == "read-only"
    assert "attached" not in flagged_doc.get("metadata", {})


def test_require_writable_lets_an_owned_run_through(tmp_path: Path) -> None:
    """Verify a run with no access recorded, or an owned one, may be written into."""
    require_writable(_make_workplan_run(tmp_path, "mine"), action="gather")
    owned = _make_workplan_run(tmp_path, "mine-too", access=Access.owned)

    require_writable(owned, action="gather")


def test_require_writable_refuses_a_read_only_run(tmp_path: Path) -> None:
    """Verify the refusal names the run, the action, the directory and `--own`."""
    run = _make_workplan_run(tmp_path, "theirs", access=Access.read_only)

    with pytest.raises(CstarError, match="'theirs' is attached read-only") as raised:
        require_writable(run, action="--repair")

    message = str(raised.value)
    assert "--repair writes into" in message
    assert str(run.output_path) in message
    assert "--own" in message


def test_require_relaunchable_lets_a_scheduled_run_through(tmp_path: Path) -> None:
    """Verify a run that was not attached may be relaunched."""
    require_relaunchable(_make_workplan_run(tmp_path, "mine"))


def test_require_relaunchable_refuses_an_attached_run(tmp_path: Path) -> None:
    """Verify the refusal names the run and where it was attached from, and says
    to start a new run that references it.
    """
    run = _make_workplan_run(tmp_path, "theirs", attached=True)

    with pytest.raises(CstarExpectationFailed, match="'theirs' was attached from") as e:
        require_relaunchable(run)

    message = str(e.value)
    assert str(run.output_path) in message
    assert "--run-id <new>" in message


def test_workplanrun_manifest_is_read_on_every_access(tmp_path: Path) -> None:
    """Verify the manifest is the one in the run directory now, not a kept one."""
    manifest = _write_manifest(tmp_path / "output", "manifest-read")
    run = _make_workplan_run(tmp_path, "manifest-read")

    assert run.manifest.id == manifest.id

    changed = manifest.model_copy(update={"name": "renamed"})
    write_run_manifest(tmp_path / "output", changed)

    assert run.manifest.name == "renamed"


def test_attached_workplanrun_manifest_is_read_once(tmp_path: Path) -> None:
    """Verify an attached run's manifest, which this machine never refreshes, is
    parsed once however many steps ask for their status.
    """
    root = tmp_path / "output"
    _write_manifest(root, "attached-once")
    write_step_record(root / "tasks" / "one", _step_record())
    run = _make_workplan_run(tmp_path, "attached-once", attached=True)

    with mock.patch(
        "cstar.orchestration.tracking.read_run_manifest", wraps=read_run_manifest
    ) as read:
        assert run.step_status("one") == "Done"
        assert run.step_status("one") == "Done"

    read.assert_called_once()


def test_scheduled_workplanrun_manifest_is_read_again(tmp_path: Path) -> None:
    """Verify a run scheduled here, whose manifest changes, is never kept."""
    _write_manifest(tmp_path / "output", "scheduled-again")
    run = _make_workplan_run(tmp_path, "scheduled-again")

    with mock.patch(
        "cstar.orchestration.tracking.read_run_manifest", wraps=read_run_manifest
    ) as read:
        run.manifest
        run.manifest

    assert read.call_count == 2


@pytest.mark.parametrize(("attached", "live"), [(False, True), (True, False)])
def test_workplanrun_is_live_unless_attached(
    tmp_path: Path, attached: bool, live: bool
) -> None:
    """Verify only an attached run is not live: its sentinels are elsewhere."""
    run = _make_workplan_run(tmp_path, "liveness", attached=attached)

    assert run.live is live


def test_workplanrun_manifest_that_is_missing_or_unreadable(tmp_path: Path) -> None:
    """Verify a run directory with no usable manifest raises a `CstarError`."""
    run = _make_workplan_run(tmp_path, "no-manifest")

    with pytest.raises(CstarError, match="'no-manifest' has no run manifest at"):
        run.manifest

    (tmp_path / "output").mkdir()
    (tmp_path / "output" / "cstar-run.yaml").write_text("run_id: [unclosed\n")
    with pytest.raises(CstarError, match="Unable to read the manifest"):
        run.manifest


def test_attached_workplanrun_step_status_reads_the_step_record(
    tmp_path: Path,
) -> None:
    """Verify an attached run, which has no sentinels, reports what its records say."""
    root = tmp_path / "output"
    _write_manifest(root, "attached-status")
    run = _make_workplan_run(tmp_path, "attached-status", attached=True)
    # a sentinel here would be a lie about another machine's run: it is not read
    path = StateRepository.sentinel_path("one", run_id="attached-status")
    path.parent.mkdir(parents=True, exist_ok=True)
    assert serialize(
        path,
        ProcessHandle(
            pid="1", name="one", run_id="attached-status", status=Status.Failed
        ),
    )

    assert run.step_status("one") == ""  # the snapshot holds no status, no record

    write_step_record(root / "tasks" / "one", _step_record())

    assert run.step_status("one") == "Done"
    assert run.step_status("no-such-step") == ""


def test_attached_workplanrun_step_status_without_a_manifest_is_empty(
    tmp_path: Path,
) -> None:
    """Verify an attached run whose manifest is gone has no step status, quietly."""
    run = _make_workplan_run(tmp_path, "attached-bare", attached=True)

    assert run.step_status("one") == ""


LEGACY_START = datetime(2026, 9, 1, 10, 30, 15, 123456, tzinfo=UTC)
"""When the records written by hand below say their run was triggered."""

LEGACY_KEYS = ("workplan_path", "trx_workplan_path", "start_at")
"""The top-level keys of a record written by cstar 0.17.0 that this release drops."""


def _write_legacy_record(
    repo: TrackingRepository, run_id: str, output_path: Path, **metadata: str
) -> Path:
    """Write a record in the shape cstar 0.17.0 wrote, where `latest_path` points.

    The record names the workplan, transformed workplan and start time itself,
    and holds the workplan name in its metadata beside `metadata`.
    """
    document = {
        "workplan_path": str(output_path.parent / "authored.yaml"),
        "trx_workplan_path": str(output_path / "legacy_transformed.yaml"),
        "output_path": str(output_path),
        "run_id": run_id,
        "start_at": LEGACY_START.isoformat(),
        "environment": {"FOO": "bar"},
        "metadata": {"name": "legacy-plan (transformed)", **metadata},
    }
    path = repo.latest_path(run_id)
    path.write_text(yaml.safe_dump(document))
    return path


def test_workplanrun_reads_a_record_written_by_cstar_0_17(tmp_path: Path) -> None:
    """Verify a 0.17.0 record loads, folding its metadata marks into the typed
    fields, keeping its identity as the fallback and its start time as `recorded_at`.
    """
    run_id = "legacy-attached"
    output_path = tmp_path / "output"
    repo = TrackingRepository()
    stamped = str(uuid4())
    _write_legacy_record(
        repo,
        run_id,
        output_path,
        uuid=stamped,
        attached="1",
        access="read-only",
    )

    found = repo.get_workplan_run_sync(run_id)

    assert found is not None
    assert found.attached is True
    assert found.live is False
    assert found.access is Access.read_only
    assert found.metadata == {KEY_RUN_UUID: stamped}
    assert found.recorded_at == LEGACY_START
    assert found.environment == {"FOO": "bar"}
    # no manifest in the run directory: the record's own words are used
    assert found.name == "legacy-plan"
    assert found.start_at == LEGACY_START
    assert found.workplan_path == tmp_path / "authored.yaml"
    assert found.trx_workplan_path == output_path / "legacy_transformed.yaml"
    assert found.legacy.name == "legacy-plan (transformed)"


@pytest.mark.asyncio
async def test_workplanrun_of_cstar_0_17_is_rewritten_in_place(tmp_path: Path) -> None:
    """Verify updating a 0.17.0 record rewrites its own history entry, in this
    release's shape: the old keys move under `legacy`, which a record read back
    from the rewrite still answers from when the run has no manifest.
    """
    run_id = "legacy-updated"
    output_path = tmp_path / "output"
    repo = TrackingRepository()
    _write_legacy_record(repo, run_id, output_path, uuid=str(uuid4()), attached="1")
    legacy_history = repo.history_path(run_id, LEGACY_START)

    updated = await repo.update_workplan_run(
        run_id, lambda run: run.sentinels.add(tmp_path / "a.sentinel")
    )

    assert updated is not None
    assert legacy_history.exists()
    assert list(repo.run_history_dir(run_id).iterdir()) == [legacy_history]
    assert repo.latest_path(run_id).resolve() == legacy_history.resolve()

    document = yaml.safe_load(legacy_history.read_text())
    assert not set(LEGACY_KEYS) & set(document)
    assert "name" not in document["metadata"]
    assert "access" not in document["metadata"]
    assert document["attached"] is True
    assert document["metadata"] == {KEY_RUN_UUID: updated.uuid}
    held = document["legacy"]
    assert held["name"] == "legacy-plan (transformed)"
    assert datetime.fromisoformat(str(held["start_at"])) == LEGACY_START
    assert Path(held["workplan_path"]) == tmp_path / "authored.yaml"
    assert Path(held["trx_workplan_path"]) == output_path / "legacy_transformed.yaml"

    reread = await repo.get_workplan_run(run_id)
    assert reread is not None
    assert not (output_path / RUN_MANIFEST_NAME).exists()
    assert reread.attached is True
    assert reread.recorded_at == LEGACY_START
    assert reread.sentinels == {tmp_path / "a.sentinel"}
    # no manifest in the run directory: what the old record said is still answered
    assert reread.name == "legacy-plan"
    assert reread.start_at == LEGACY_START
    assert reread.workplan_path == tmp_path / "authored.yaml"
    assert reread.trx_workplan_path == output_path / "legacy_transformed.yaml"


def test_workplanrun_keeps_an_existing_legacy_block_over_the_old_keys(
    tmp_path: Path,
) -> None:
    """Verify the values of a nested `legacy` block win over the 0.17.0 top-level
    keys, which fill only what the block leaves empty.
    """
    document = {
        "output_path": str(tmp_path),
        "run_id": "both-spellings",
        "workplan_path": str(tmp_path / "old-authored.yaml"),
        "start_at": LEGACY_START.isoformat(),
        "metadata": {"name": "old-name"},
        "legacy": {"name": "kept-name", "workplan_path": str(tmp_path / "kept.yaml")},
    }

    run = WorkplanRun.model_validate(document)

    assert run.legacy.name == "kept-name"
    assert run.legacy.workplan_path == tmp_path / "kept.yaml"
    assert run.legacy.start_at == LEGACY_START


def test_workplanrun_of_a_run_before_the_manifest_takes_its_identity_from_the_record(
    tmp_path: Path,
) -> None:
    """Verify a run scheduled before `cstar-run.yaml` existed, recorded in the
    0.17.0 shape without a uuid or attachment marks, answers from the record.
    """
    run_id = "pre-manifest"
    output_path = tmp_path / "output"
    (output_path / "tasks").mkdir(parents=True)
    trx = output_path / "workplan_transformed.yaml"
    trx.touch()
    document = {
        "workplan_path": str(tmp_path / "authored.yaml"),
        "trx_workplan_path": str(trx),
        "output_path": str(output_path),
        "run_id": run_id,
        "start_at": LEGACY_START.isoformat(),
        "metadata": {"name": "old-plan (transformed)"},
    }
    repo = TrackingRepository()
    repo.latest_path(run_id).write_text(yaml.safe_dump(document))

    found = repo.get_workplan_run_sync(run_id)

    assert found is not None
    assert not (output_path / RUN_MANIFEST_NAME).exists()
    assert found.name == "old-plan"
    assert found.start_at == LEGACY_START
    assert found.trx_workplan_path == trx
    assert found.workplan_path == tmp_path / "authored.yaml"
    assert found.attached is False
    assert found.live is True
    assert found.access is Access.owned
    assert found.uuid == ""
    assert found.metadata == {}


def test_workplanrun_derives_its_identity_from_the_manifest(tmp_path: Path) -> None:
    """Verify name, start, workplan paths come from the run's manifest, and none
    of them is written into the record.
    """
    run_id = "thin"
    output_path = tmp_path / "output"
    _write_manifest(output_path, run_id, workplan_path="/some/where/plan.yaml")
    trx = output_path / "plan_transformed.yaml"
    trx.touch()
    repo = TrackingRepository()
    persisted = repo.put_workplan_run_sync(
        _make_workplan_run(tmp_path, run_id, metadata={KEY_RUN_UUID: str(uuid4())})
    )

    document = yaml.safe_load(persisted.read_text())
    assert not set(LEGACY_KEYS) & set(document)
    assert "name" not in document["metadata"]

    found = repo.get_workplan_run_sync(run_id)

    assert found is not None
    assert found.name == run_id
    assert found.start_at == MANIFEST_START
    assert found.start_at.tzinfo is not None
    assert found.workplan_path == Path("/some/where/plan.yaml")
    assert found.trx_workplan_path == trx
    assert found.legacy.name == ""
    assert found.legacy.trx_workplan_path is None


def test_workplanrun_start_is_the_latest_attempts_else_the_manifests_creation(
    tmp_path: Path,
) -> None:
    """Verify `start_at` follows the latest attempt, falls back to the manifest's
    creation without one, and is aware even when the manifest holds a naive time.
    """
    root = tmp_path / "output"
    manifest = _write_manifest(root, "attempts")
    later = datetime(2026, 10, 16, 8, 30, tzinfo=UTC)

    resumed = manifest.model_copy(
        update={"attempts": [*manifest.attempts, Attempt(start_at=later)]}
    )
    write_run_manifest(root, resumed)
    assert _make_workplan_run(tmp_path, "attempts").start_at == later

    write_run_manifest(root, manifest.model_copy(update={"attempts": []}))
    created = _make_workplan_run(tmp_path, "attempts").start_at
    assert created == MANIFEST_START
    assert created.tzinfo is not None


def test_workplanrun_transformed_workplan_is_named_for_the_authored_stem(
    tmp_path: Path,
) -> None:
    """Verify the transformed workplan is `<stem>_transformed.yaml`, falling back
    to the only `*_transformed.yaml` of the run directory, and failing when there
    is none, or several and no way to choose.
    """
    root = tmp_path / "output"
    _write_manifest(root, "trx", workplan_path="/some/where/plan.yaml")

    with pytest.raises(CstarError, match="holds no transformed workplan"):
        _make_workplan_run(tmp_path, "trx").trx_workplan_path

    other = root / "other_transformed.yaml"
    other.touch()
    assert _make_workplan_run(tmp_path, "trx").trx_workplan_path == other

    named = root / "plan_transformed.yaml"
    named.touch()
    assert _make_workplan_run(tmp_path, "trx").trx_workplan_path == named

    named.unlink()
    (root / "third_transformed.yaml").touch()
    with pytest.raises(CstarError, match="more than one transformed workplan"):
        _make_workplan_run(tmp_path, "trx").trx_workplan_path


@pytest.mark.parametrize("legacy", [True, False])
def test_workplanrun_finds_the_yml_transformed_workplan_of_cstar_0_17(
    tmp_path: Path, legacy: bool
) -> None:
    """Verify a run of 0.17 whose plan is `plan_transformed.yml` is found by its
    directory, with a record that still holds the path it was written at and
    with a fresh one whose `legacy` is empty, and that the `.yaml` this release
    wrote on re-entering the run wins over the `.yml` beside it.

    Parameters
    ----------
    legacy : bool
        Whether the record holds the 0.17 path of the plan.
    """
    root = tmp_path / "output"
    _write_manifest(root, "yml", workplan_path="/some/where/plan.yml")
    trx = root / "plan_transformed.yml"
    trx.touch()
    overrides = {"legacy": {"trx_workplan_path": trx}} if legacy else {}

    run = _make_workplan_run(tmp_path, "yml", **overrides)
    assert run.trx_workplan_path == trx
    assert (run.legacy.trx_workplan_path == trx) is legacy

    rewritten = root / "plan_transformed.yaml"
    rewritten.touch()
    assert _make_workplan_run(tmp_path, "yml", **overrides).trx_workplan_path == (
        rewritten
    )


def test_workplanrun_chooses_among_several_transformed_workplans_by_the_manifest(
    tmp_path: Path,
) -> None:
    """Verify, of several plans, the one named for the authored stem the manifest
    records is the run's, a `.yml` authored workplan included.
    """
    root = tmp_path / "output"
    _write_manifest(root, "several", workplan_path="/some/where/plan.yml")
    (root / "other_transformed.yml").touch()
    named = root / "plan_transformed.yml"
    named.touch()

    assert _make_workplan_run(tmp_path, "several").trx_workplan_path == named


def test_workplanrun_prefers_the_legacy_path_to_refusing_several_transformed_workplans(
    tmp_path: Path,
) -> None:
    """Verify the path a record of an older release holds answers when the
    directory holds several plans and the manifest names none of them, and that
    without it the refusal stands.
    """
    root = tmp_path / "output"
    _write_manifest(root, "several-legacy")
    (root / "a_transformed.yml").touch()
    (root / "b_transformed.yaml").touch()
    recorded = root / "a_transformed.yml"

    with pytest.raises(CstarError, match="more than one transformed workplan"):
        _make_workplan_run(tmp_path, "several-legacy").trx_workplan_path

    run = _make_workplan_run(
        tmp_path, "several-legacy", legacy={"trx_workplan_path": recorded}
    )
    assert run.trx_workplan_path == recorded


def test_workplanrun_workplan_path_falls_back_to_the_transformed_workplan(
    tmp_path: Path,
) -> None:
    """Verify a run whose manifest records no authored workplan answers with the
    transformed one.
    """
    root = tmp_path / "output"
    _write_manifest(root, "no-workplan")
    trx = root / "plan_transformed.yaml"
    trx.touch()

    assert _make_workplan_run(tmp_path, "no-workplan").workplan_path == trx


def test_workplanrun_without_manifest_or_legacy_falls_back_to_the_record(
    tmp_path: Path,
) -> None:
    """Verify a thin record whose run has no manifest starts when it was recorded
    and has no name.
    """
    recorded = datetime(2026, 8, 3, 4, 5, 6, tzinfo=UTC)
    run = _make_workplan_run(tmp_path, "bare", recorded_at=recorded)

    assert run.name == ""
    assert run.start_at == recorded
    assert run.legacy.start_at is None
    with pytest.raises(CstarError, match="holds no transformed workplan"):
        run.workplan_path


def test_workplanrun_reads_the_manifest_once_for_what_it_derives(
    tmp_path: Path,
) -> None:
    """Verify name, start and both workplan paths cost one manifest read per
    instance, even for a run scheduled here whose `manifest` is otherwise read afresh.
    """
    root = tmp_path / "output"
    _write_manifest(root, "once", workplan_path="/some/where/plan.yaml")
    (root / "plan_transformed.yaml").touch()
    run = _make_workplan_run(tmp_path, "once")

    with mock.patch(
        "cstar.orchestration.tracking.read_run_manifest", wraps=read_run_manifest
    ) as read:
        assert run.name == "once"
        assert run.start_at == MANIFEST_START
        assert run.workplan_path == Path("/some/where/plan.yaml")
        assert run.trx_workplan_path == root / "plan_transformed.yaml"
        assert run.name == "once"

    read.assert_called_once()


def test_workplanrun_does_not_keep_a_failed_manifest_read(tmp_path: Path) -> None:
    """Verify a manifest that cannot be read yet is asked for again later: the
    fallbacks are used meanwhile, and the manifest once it is there.
    """
    root = tmp_path / "output"
    run = _make_workplan_run(tmp_path, "late")
    assert run.name == ""

    _write_manifest(root, "late")

    assert run.name == "late"
    assert run.start_at == MANIFEST_START


def test_reanchored_workplanrun_derives_the_transformed_workplan_from_the_new_directory(
    tmp_path: Path,
) -> None:
    """Verify a record that follows a moved run reads that run's manifest and finds
    the transformed workplan beside it, however the old directory was named.
    """
    run_id = "relocated"
    recorded = tmp_path / "old-data" / "workplan_runs" / run_id
    current = StateDirectoryManager.data_dir(run_id)
    _write_manifest(current, run_id, workplan_path="/some/where/plan.yaml")
    (current / "plan_transformed.yaml").touch()
    run = _make_workplan_run(tmp_path, run_id, output_path=recorded)

    # reading the old (absent) directory first must not be remembered
    assert run.name == ""
    moved = run.reanchored()

    assert moved.output_path == current
    assert moved.name == run_id
    assert moved.trx_workplan_path == current / "plan_transformed.yaml"
    assert moved.workplan_path == Path("/some/where/plan.yaml")


def _track(run_id: str, directory: Path) -> WorkplanRun:
    """Track `run_id` at `directory`."""
    record = WorkplanRun(output_path=directory, run_id=run_id)
    TrackingRepository().put_workplan_run_sync(record)
    return record


def test_require_writable_refuses_an_output_root(hello_world_bp_path: Path) -> None:
    """Verify a writer refuses an old record that names the data home."""
    root = DirectoryManager.data_home()
    track_old_root_run(root, "old", hello_world_bp_path)
    record = TrackingRepository().get_workplan_run_sync("old")
    assert record is not None

    with pytest.raises(CstarError, match="which is the C-Star data home, so C-Star"):
        require_writable(record, action="gather")


def _data_home_run(run_id: str) -> Path:
    runs = StateDirectoryManager.workplan_runs_dir() / run_id
    write_identity(runs, run_id)
    _track(run_id, runs)
    return runs


def _pre_manifest_run(run_id: str) -> Path:
    directory = DirectoryManager.data_home() / run_id
    (directory / "tasks").mkdir(parents=True)
    _track(run_id, directory)
    return directory


def _attached_run(run_id: str) -> Path:
    directory = DirectoryManager.data_home().parent / "colleague" / "pacific-2009"
    write_identity(directory, run_id)
    _track(run_id, directory)
    return directory


def _project_runs() -> Path:
    runs = DirectoryManager.project_runs_home()
    assert runs is not None
    return runs


def _promoted_copy(run_id: str) -> Path:
    directory = _project_runs() / run_id
    write_identity(directory, run_id)
    _track(run_id, directory)
    return directory


def _promoted_link(run_id: str) -> Path:
    target = _data_home_run(run_id)
    link = _project_runs() / run_id
    link.parent.mkdir(parents=True)
    link.symlink_to(target)
    return link


def _absent_run(run_id: str) -> Path:
    return DirectoryManager.data_home() / "elsewhere"


@pytest.mark.parametrize(
    "build",
    [
        _data_home_run,
        _pre_manifest_run,
        _attached_run,
        _promoted_copy,
        _promoted_link,
        _absent_run,
    ],
    ids=lambda build: build.__name__.strip("_"),
)
def test_not_own_reason_accepts_every_shape_a_run_has(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, build: t.Callable[[str], Path]
) -> None:
    """Verify the directory of each kind of run today is its own."""
    monkeypatch.setenv(ENV_CSTAR_PROJECT_HOME, str(tmp_path / "project"))
    run_id = "pac" if build is _attached_run else "run-1"

    assert not_own_reason(build(run_id), run_id) == ""


@pytest.mark.parametrize(
    ("directory", "why"),
    [
        ("data home", "is the C-Star data home"),
        ("another parent", "is not named for the run and holds no run manifest"),
        ("holder", "holds run 'other'"),
    ],
)
def test_not_own_reason_refuses_a_directory_that_is_not_the_runs(
    tmp_path: Path, directory: str, why: str
) -> None:
    """Verify a shared root, an unnamed parent and a holder of another run are refused."""
    parent = tmp_path / "cstar"
    parent.mkdir()
    other = tmp_path / "holder" / "other"
    write_identity(other, "other")
    _track("other", other)
    chosen = {
        "data home": DirectoryManager.data_home(),
        "another parent": parent,
        "holder": tmp_path / "holder",
    }[directory]

    assert why in not_own_reason(chosen, "run-1")


def test_not_own_reason_refuses_a_directory_it_cannot_inspect(tmp_path: Path) -> None:
    """Verify a check that fails on the file system refuses with the reason,
    rather than raising out of every command that reads a run.
    """
    directory = tmp_path / "run-1"
    directory.mkdir()
    stale = OSError(errno.ESTALE, "Stale file handle")

    with mock.patch.object(
        TrackingRepository, "list_latest_runs_sync", side_effect=stale
    ):
        why = not_own_reason(directory, "run-1")

    assert why == f"cannot be inspected ({stale})"


def test_resolved_keeps_a_path_that_cannot_be_resolved() -> None:
    """Verify a directory whose links cannot be resolved is still compared, as
    an absolute path.
    """
    with mock.patch.object(Path, "resolve", side_effect=RuntimeError("loop")):
        assert _resolved(Path("relative/run")) == Path.cwd() / "relative" / "run"


def test_not_own_reason_without_other_runs_reads_no_record(tmp_path: Path) -> None:
    """Verify a check that leaves other runs out never lists the tracking
    records, and so accepts a directory holding another run's.
    """
    other = tmp_path / "holder" / "other"
    write_identity(other, "other")
    _track("other", other)
    holder = tmp_path / "holder"
    write_identity(holder, "holder")

    with mock.patch.object(
        TrackingRepository,
        "list_latest_runs_sync",
        side_effect=AssertionError("listed every tracking record"),
    ):
        assert not_own_reason(holder, "holder", other_runs=False) == ""
    assert "holds run 'other'" in not_own_reason(holder, "holder")
