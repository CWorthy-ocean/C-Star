"""Tests for `cstar run pause` and `cstar run cancel`."""

import typing as t
from pathlib import Path
from unittest import mock

import pytest
from click.testing import Result
from typer.testing import CliRunner

from cstar.cli.run.cancel import app
from cstar.orchestration.dag_runner import CancelOutcome, DagStatus
from cstar.orchestration.models import Application
from cstar.orchestration.orchestration import LiveStep, LiveWorkplan, Status
from cstar.orchestration.tracking import Access, WorkplanRun

LOOKUP = "cstar.cli.workplan.shared.TrackingRepository.get_workplan_run"
CLI = "cstar.cli.run.cancel"
RUN_ID = "my-run"
AUTHORED = "/home/me/my-workplan.yaml"


class _Setup(t.NamedTuple):
    cancel_run_steps: mock.AsyncMock
    load_run_state: mock.AsyncMock
    refresh: mock.Mock


def _outcome(
    step: str, before: Status, after: Status | None = Status.Cancelled, error: str = ""
) -> CancelOutcome:
    return CancelOutcome(
        step=step,
        launcher="local",
        job_id=f"job-{step}",
        before=before,
        after=after,
        error=error,
    )


def _workplan(tmp_path: Path) -> LiveWorkplan:
    """Steps `a` -> `b` and `c`, which depends on nothing."""
    bp = tmp_path / "blueprint.yaml"
    bp.touch()
    steps = [
        LiveStep(
            name=name,
            application=Application.HELLO_WORLD,
            blueprint=bp,
            working_dir=tmp_path / name,
            depends_on=deps,
        )
        for name, deps in [("a", []), ("b", ["a"]), ("c", [])]
    ]
    return mock.Mock(spec=LiveWorkplan, steps=steps, pre_run=False)


@pytest.fixture
def setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> t.Iterator[tuple[_Setup, WorkplanRun]]:
    """Patch everything the commands reach for, around a tracked run."""
    run = WorkplanRun(output_path=tmp_path, run_id=RUN_ID)
    cancel = mock.AsyncMock(return_value=[])
    load = mock.AsyncMock(return_value=DagStatus({}))
    refresh = mock.Mock()
    with (
        mock.patch(LOOKUP, mock.AsyncMock(return_value=run)),
        mock.patch.object(
            WorkplanRun, "trx_workplan_path", new_callable=mock.PropertyMock
        ),
        mock.patch.object(
            WorkplanRun,
            "workplan_path",
            new_callable=mock.PropertyMock,
            return_value=Path(AUTHORED),
        ),
        mock.patch(f"{CLI}.require_writable"),
        mock.patch(f"{CLI}.LiveWorkplan.load", return_value=_workplan(tmp_path)),
        mock.patch(f"{CLI}.get_launcher", return_value=mock.Mock()),
        mock.patch(f"{CLI}.cancel_run_steps", cancel),
        mock.patch(f"{CLI}.load_run_state", load),
        mock.patch(f"{CLI}.refresh_run_manifest", refresh),
    ):
        yield _Setup(cancel, load, refresh), run


def _invoke(*args: str, input: str | None = None) -> Result:
    return CliRunner().invoke(app, list(args), input=input, color=False)


def test_pause_cancels_only_queued_steps(setup: tuple[_Setup, WorkplanRun]) -> None:
    """Verify pause leaves running steps alone and cancel includes them."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("b", Status.Submitted)]

    assert _invoke("pause", RUN_ID).exit_code == 0
    assert mocks.cancel_run_steps.call_args.kwargs == {
        "include_running": False,
        "dry_run": False,
    }

    result = _invoke("cancel", RUN_ID, "--yes")
    assert result.exit_code == 0, result.output
    assert mocks.cancel_run_steps.call_args.kwargs == {
        "include_running": True,
        "dry_run": False,
    }


@pytest.mark.parametrize("verb", ["pause", "cancel"])
def test_dry_run_cancels_and_refreshes_nothing(
    setup: tuple[_Setup, WorkplanRun], verb: str
) -> None:
    """Verify a dry run lists what would be cancelled and writes no record."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("b", Status.Submitted, None)]

    result = _invoke(verb, RUN_ID, "--dry-run")

    assert result.exit_code == 0, result.output
    assert "Would cancel 'b' (local job job-b, queued)" in result.output
    assert mocks.cancel_run_steps.call_args.kwargs["dry_run"] is True
    assert mocks.load_run_state.call_args.kwargs == {"persist": False}
    mocks.refresh.assert_not_called()


@pytest.mark.parametrize("verb", ["pause", "cancel"])
@pytest.mark.parametrize("access", [Access.read_only, Access.owned])
def test_an_attached_run_is_refused(
    setup: tuple[_Setup, WorkplanRun], verb: str, access: Access
) -> None:
    """Verify an attached run, even one taken over with `--own`, is refused."""
    mocks, run = setup
    attached = run.model_copy(update={"attached": True, "access": access})
    with mock.patch(LOOKUP, mock.AsyncMock(return_value=attached)):
        result = _invoke(verb, RUN_ID, *(["--yes"] if verb == "cancel" else []))

    assert result.exit_code == 1
    assert "attached" in result.output
    mocks.cancel_run_steps.assert_not_called()


def test_a_failed_outcome_exits_1_and_names_the_step(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify every outcome is printed, and a failure sets the exit code."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [
        _outcome("a", Status.Submitted),
        _outcome("c", Status.Submitted, None, "it runs on another host"),
    ]

    result = _invoke("pause", RUN_ID)

    assert result.exit_code == 1
    assert "Cancelled 'a' (local job job-a, was queued)" in result.output
    assert "Could not cancel 'c': it runs on another host" in result.output


@pytest.mark.parametrize("verb", ["pause", "cancel"])
def test_a_scheduler_error_is_one_line_and_exit_1(
    setup: tuple[_Setup, WorkplanRun], verb: str
) -> None:
    """Verify an error other than a C-Star one is reported, not a traceback."""
    mocks, _ = setup
    mocks.cancel_run_steps.side_effect = RuntimeError("sacct: cannot reach slurmdbd")

    result = _invoke(verb, RUN_ID, "--dry-run")

    assert result.exit_code == 1
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert f"Unable to {verb} run {RUN_ID!r}: sacct: cannot reach slurmdbd" in (
        result.output
    )
    mocks.refresh.assert_not_called()


def test_a_step_that_ended_by_itself_is_not_a_failure(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify a step that finished first is reported and exits 0."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("a", Status.Running, Status.Done)]

    result = _invoke("cancel", RUN_ID, "--yes")

    assert result.exit_code == 0
    assert "'a' ended on its own (Done)" in result.output


@pytest.mark.parametrize(
    ("verb", "what"), [("pause", "queued"), ("cancel", "queued or running")]
)
def test_nothing_to_cancel_exits_0(
    setup: tuple[_Setup, WorkplanRun], verb: str, what: str
) -> None:
    """Verify an empty selection is one line and exit code 0."""
    result = _invoke(verb, RUN_ID, *(["--yes"] if verb == "cancel" else []))

    assert result.exit_code == 0
    assert f"Nothing to {verb}: no step of run 'my-run' is {what}." in result.output


def test_cancel_asks_before_stopping_a_running_step(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify answering no cancels nothing and exits 1."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("a", Status.Running)]

    result = _invoke("cancel", RUN_ID, input="n\n")

    assert result.exit_code == 1
    assert "Stop 1 running step(s)?" in result.output
    assert "job-a" in result.output
    assert "Nothing was cancelled." in result.output
    assert [c.kwargs["dry_run"] for c in mocks.cancel_run_steps.call_args_list] == [
        True
    ]


def test_cancel_with_no_answer_exits_1_cleanly(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify end of input at the prompt is a no, not a traceback."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("a", Status.Running)]

    result = _invoke("cancel", RUN_ID, input="")

    assert result.exit_code == 1
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert "Nothing was cancelled." in result.output


def test_cancel_asks_nothing_for_queued_steps_or_with_yes(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify only a running step is asked about, and --yes skips the question."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("b", Status.Submitted)]
    assert _invoke("cancel", RUN_ID).exit_code == 0

    mocks.cancel_run_steps.return_value = [_outcome("a", Status.Running)]
    result = _invoke("cancel", RUN_ID, "--yes")
    assert result.exit_code == 0
    assert "Stop 1" not in result.output


def test_pause_never_prompts(setup: tuple[_Setup, WorkplanRun]) -> None:
    """Verify pause does not ask, and says which steps keep running."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("b", Status.Submitted)]
    mocks.load_run_state.return_value = DagStatus(
        {"a": Status.Running, "b": Status.Cancelled}
    )

    result = _invoke("pause", RUN_ID, input="")

    assert result.exit_code == 0, result.output
    assert "Stop" not in result.output
    assert "Still running, and left to finish: a." in result.output
    assert mocks.refresh.call_count == 1


def test_pause_does_not_promise_a_queue_behind_a_running_chain_segment(
    setup: tuple[_Setup, WorkplanRun], tmp_path: Path
) -> None:
    """Verify the hint of a run with an array chain says submitting waits for the
    running segment, not that the submitted steps queue behind it.
    """
    mocks, _ = setup
    bp = tmp_path / "blueprint.yaml"
    steps = [
        LiveStep(
            name=name,
            application=Application.HELLO_WORLD,
            blueprint=bp,
            working_dir=tmp_path / name,
            depends_on=deps,
            compute_overrides={"scheduler": {"chain_submission": "array"}},
        )
        for name, deps in [("a", []), ("b", ["a"]), ("c", ["b"])]
    ]
    chained = mock.Mock(spec=LiveWorkplan, steps=steps, pre_run=False)
    mocks.cancel_run_steps.return_value = [_outcome("c", Status.Submitted)]
    mocks.load_run_state.return_value = DagStatus({"b": Status.Running})

    with mock.patch(f"{CLI}.LiveWorkplan.load", return_value=chained):
        result = _invoke("pause", RUN_ID)

    output = " ".join(result.output.split())
    assert result.exit_code == 0, result.output
    assert "queue behind" not in output
    assert "submitting is refused until it has" in output


def test_a_failure_to_refresh_the_records_is_not_an_error(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify record-keeping never changes the exit code."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("b", Status.Submitted)]
    mocks.load_run_state.side_effect = OSError("disk")

    assert _invoke("pause", RUN_ID).exit_code == 0


def test_the_resume_hint_follows_a_stopped_running_step(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify --resume is suggested only when a running step was stopped, and the
    resubmit command names the authored workplan and the run-id.
    """
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("b", Status.Submitted)]
    queued = _invoke("cancel", RUN_ID, "--yes")
    assert "--resume" not in queued.output
    assert f"cstar workplan submit {AUTHORED} --run-id {RUN_ID}" in queued.output

    mocks.cancel_run_steps.return_value = [_outcome("a", Status.Running)]
    running = _invoke("cancel", RUN_ID, "--yes")
    assert "Stopped while running: 'a'. Add --resume" in running.output
    assert "output is deleted when it starts again" in running.output

    paused = _invoke("pause", RUN_ID)
    assert "--resume" not in paused.output


def _flagged_workplan(tmp_path: Path, *, pre_run: bool) -> LiveWorkplan:
    """Steps `a` -> `b` -> `c`, each flagged for submission as one array."""
    steps = [
        LiveStep(
            name=name,
            application=Application.HELLO_WORLD,
            blueprint=tmp_path / "blueprint.yaml",
            working_dir=tmp_path / name,
            depends_on=deps,
            compute_overrides={"scheduler": {"chain_submission": "array"}},
        )
        for name, deps in [("a", []), ("b", ["a"]), ("c", ["b"])]
    ]
    return mock.Mock(spec=LiveWorkplan, steps=steps, pre_run=pre_run)


def test_pause_keeps_the_queue_behind_hint_for_a_plan_without_chains(
    setup: tuple[_Setup, WorkplanRun],
) -> None:
    """Verify a plan with no array chain keeps the hint that submitted steps queue
    behind a step still running.
    """
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("b", Status.Submitted)]
    mocks.load_run_state.return_value = DagStatus({"a": Status.Running})

    result = _invoke("pause", RUN_ID)

    output = " ".join(result.output.split())
    assert result.exit_code == 0, result.output
    assert "queue behind it" in output
    assert "submitting is refused" not in output


def test_pause_keeps_the_queue_behind_hint_for_a_pre_run(
    setup: tuple[_Setup, WorkplanRun], tmp_path: Path
) -> None:
    """Verify a pre-run submits no array, so flagged steps do not change the hint."""
    mocks, _ = setup
    mocks.cancel_run_steps.return_value = [_outcome("c", Status.Submitted)]
    mocks.load_run_state.return_value = DagStatus({"b": Status.Running})
    pre_run = _flagged_workplan(tmp_path, pre_run=True)

    with mock.patch(f"{CLI}.LiveWorkplan.load", return_value=pre_run):
        result = _invoke("pause", RUN_ID)

    output = " ".join(result.output.split())
    assert result.exit_code == 0, result.output
    assert "queue behind it" in output
    assert "submitting is refused" not in output
