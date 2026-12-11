"""The run's pin of a ROMS build, as one step or one submit sees it.

A workflow run pins the build cache entry its steps share, one pin file per build
identity (`RomsBuildIdentity`), so that steps that compile or look the build up at
the same time all run the same bytes. `RunPin` is the protocol on one pin file:
read the pin when this step may use it, remember one it could not, and move the
pin to the entry the step ended up with. `pin_key_refusal` compares a step's build
key with a pin's.
"""

from collections.abc import Callable, Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import TYPE_CHECKING

from cstar.applications.ucla_roms.models import APP_NAME
from cstar.base.exceptions import CstarError
from cstar.execution.file_system import LockTimeoutError
from cstar.io.build_cache import (
    BuildReuse,
    create_pin,
    entry_locked,
    pin_locked,
    pin_path,
    read_pin,
    replace_pin,
)
from cstar.roms.build_key import (
    BUILD_KEY_ENTRY,
    EXE_SHA256_ENTRY,
    PIN_DRIFT_FIELDS,
    PIN_DRIFT_MAKE_VARIABLES,
    RomsBuildIdentity,
    RomsBuildKey,
    RomsBuildPin,
    read_build_record,
)
from cstar.roms.file_system import BUILD_RECORD_NAME

if TYPE_CHECKING:
    import logging

    from cstar.roms.build_entry import RomsBuildEntry


def pin_key_refusal(
    pin: RomsBuildPin, key: RomsBuildKey
) -> tuple[str | None, list[str]]:
    """Compare a step's build key with a pin's under the pin's drift rule.

    Parameters
    ----------
    pin : RomsBuildPin
        The run's pin.
    key : RomsBuildKey
        The key of the step, naming the pin's commits.

    Returns
    -------
    tuple[str | None, list[str]]
        Why the pin cannot be used, naming the build differences, or `None`;
        then the environment differences the pin tolerates (`PIN_DRIFT_FIELDS`).
    """
    build, environment = key.split_differences(
        pin.build_key,
        environment_fields=PIN_DRIFT_FIELDS,
        environment_make_variables=PIN_DRIFT_MAKE_VARIABLES,
    )
    if build:
        return "it was built with different settings: " + "; ".join(build), []
    return None, environment


class RunPin:
    """One build identity's pin in a run, as one step or one submit sees it.

    Holds the pin this step found unusable (`rejected`), so that the step moves the
    pin instead of using it again. `settle_locked` and `try_follow` expect the
    caller to hold the pin's lock (`locked`); `settle` takes it itself, and `usable`
    reads the pin without it.

    Parameters
    ----------
    reuse : BuildReuse
        How the job uses the build cache; its `rebuild_request` decides which pins
        the step may use.
    file : Path
        The pin file of the build identity (`pin_path`).
    step : str
        The name of the step, recorded in a pin it makes.
    log : logging.Logger
        Where the pin warns: record-keeping never stops a run.
    """

    def __init__(
        self, reuse: BuildReuse, file: Path, *, step: str, log: "logging.Logger"
    ) -> None:
        self.reuse = reuse
        self.file = file
        self.step = step
        self.log = log
        self.rejected: RomsBuildPin | None = None
        """The run's pin this step found it could not use."""

    @classmethod
    def locate(
        cls,
        reuse: BuildReuse | None,
        identity: Callable[[], RomsBuildIdentity],
        *,
        step: str,
        log: "logging.Logger",
    ) -> "RunPin | None":
        """Locate the pin file of a step's build identity.

        Parameters
        ----------
        reuse : BuildReuse or None
            How the job uses the build cache.
        identity : Callable[[], RomsBuildIdentity]
            Describes the step's build.
        step : str
            The name of the step.
        log : logging.Logger
            Where the pin warns.

        Returns
        -------
        RunPin or None
            The pin at ``<pins dir>/ucla_roms/<identity digest>.json``; `None` when
            the run has no pin directory (no `BuildReuse`, or a bare ``cstar
            blueprint run`` or the Python API) or the identity cannot be computed
            (warned: record-keeping never stops a run).
        """
        if reuse is None or reuse.pins_dir is None:
            return None
        try:
            digest = identity().digest()
        except Exception as e:
            log.warning(
                f"Not using the run's ROMS build pin: the build identity cannot be "
                f"computed ({e})"
            )
            return None
        return cls(
            reuse, pin_path(reuse.pins_dir, APP_NAME, digest), step=step, log=log
        )

    def usable(self) -> RomsBuildPin | None:
        """Read the run's pin, unless this step may not use it.

        Returns
        -------
        RomsBuildPin or None
            `None` when there is no readable pin, when a fresh build was requested
            that the pin was not made for (a non-empty `rebuild_request` that
            differs from the pin's), or when this step found the pin unusable.
        """
        content = read_pin(self.file)
        pin = None if content is None else RomsBuildPin.from_record(content)
        if pin is None or pin == self.rejected:
            return None
        request = self.reuse.rebuild_request
        if request and pin.rebuild_request != request:
            return None
        return pin

    def reject(self, pin: RomsBuildPin, reason: str) -> None:
        """Remember that this step cannot use `pin`, and say so."""
        self.rejected = pin
        self.log.warning(
            f"The run's pinned ROMS build {pin.cache_digest} cannot be used: "
            f"{reason}. This step uses a fresh one and the run's pin moves to it."
        )

    @contextmanager
    def locked(self, purpose: str) -> Iterator[bool]:
        """Hold the exclusive lock of the pin, or warn once that it could not be had.

        Lock order: a pin lock is always taken before any cache entry lock
        (`publish_build`, `entry_locked`), never after. Take it here, then the
        entry locks inside the block.

        Parameters
        ----------
        purpose : str
            What the caller wanted the lock for, finishing the warning "Could not
            lock the run's ROMS build pin ... to <purpose>".

        Yields
        ------
        bool
            `True` while the lock is held; `False`, with a warning, when another
            holder kept it for `CACHE_LOCK_TIMEOUT` seconds (the caller decides
            what to do without it). Errors raised in the block pass through
            unchanged, including a `LockTimeoutError` of the block's own.
        """
        with ExitStack() as stack:
            try:
                stack.enter_context(pin_locked(self.file))
            except LockTimeoutError as e:
                self.log.warning(
                    f"Could not lock the run's ROMS build pin {self.file} to "
                    f"{purpose}: {e}"
                )
                held = False
            else:
                held = True
            yield held

    def try_follow(
        self, pin: RomsBuildPin, follow: Callable[[RomsBuildPin], str | None]
    ) -> bool:
        """Make the step run the build `pin` names.

        Parameters
        ----------
        pin : RomsBuildPin
            The run's pin, read under its lock.
        follow : Callable[[RomsBuildPin], str | None]
            Makes the step run the pin's build; returns why it cannot, or `None`
            when the step now runs it.

        Returns
        -------
        bool
            `True` when the step now runs the pinned build; `False`, with a
            warning, when it cannot (the pin is then rejected, so the caller moves
            it).
        """
        reason = follow(pin)
        if reason is None:
            return True
        self.reject(pin, reason)
        return False

    def settle(
        self,
        entry: "RomsBuildEntry",
        *,
        follow: Callable[[RomsBuildPin], str | None] | None,
    ) -> None:
        """Pin the cache entry the step adopted, unless the run has pinned one.

        Best effort: a pin that cannot be locked or written is warned about and the
        step carries on with the build it has.

        Parameters
        ----------
        entry : RomsBuildEntry
            The cache entry the step adopted.
        follow : Callable[[RomsBuildPin], str | None] or None
            See `settle_locked`.
        """
        try:
            with self.locked("pin the build it adopted") as held:
                if held:
                    self.settle_locked(entry, follow=follow)
                # otherwise the pin is left as it is
        except (LockTimeoutError, OSError, CstarError, ValueError) as e:
            self.log.warning(
                f"Could not pin the ROMS build {entry.path} for the run: {e}; "
                "this step carries on with its build"
            )

    def settle_locked(
        self,
        entry: "RomsBuildEntry",
        *,
        follow: Callable[[RomsBuildPin], str | None] | None,
    ) -> None:
        """Make the run's pin name `entry`, or make the step run the pin's build.

        Called under `locked`, which is taken before any entry lock; the entry's
        record is read under its shared lock. The first step to get here creates
        the pin (an exclusive create). A pin that already names this entry is left.
        A pin this step found unusable, or one made for another fresh-build request
        than this step's non-empty one, is replaced, keeping the old pin in its
        history, with a warning that the run now uses another build. A pin that
        another step made first is followed (`try_follow`), and replaced only if it
        cannot be.

        Parameters
        ----------
        entry : RomsBuildEntry
            The cache entry the step has adopted or published.
        follow : Callable[[RomsBuildPin], str | None] or None
            Makes the step run a pin another step made: it returns why it cannot,
            or `None` when the step now runs it. `None` for a submit, which holds
            no step.

        Raises
        ------
        ValueError
            If the entry's build record cannot be pinned.
        OSError
            If the pin cannot be written.
        """
        mine = self._describe(entry)
        content = read_pin(self.file)
        if content is None:
            if create_pin(self.file, mine.record()):
                self.log.info(f"Pinned the ROMS build {entry.path} for the run")
                return
            content = read_pin(self.file)
        existing = None if content is None else RomsBuildPin.from_record(content)
        request = mine.rebuild_request
        other_request = (
            existing is not None
            and bool(request)
            and existing.rebuild_request != request
        )
        if (
            existing is not None
            and existing.cache_digest == mine.cache_digest
            and existing.exe_sha256 == mine.exe_sha256
            and not other_request
        ):
            return
        if (
            existing is not None
            and existing != self.rejected
            and not other_request
            and follow is not None
            and self.try_follow(existing, follow)
        ):
            return
        replace_pin(self.file, mine.record())
        if existing is None or existing != self.rejected or follow is None:
            self.log.warning(
                f"The run's ROMS build is now {entry.path}"
                + (
                    f", not {existing.cache_digest}"
                    if existing is not None
                    else " (the earlier pin could not be read)"
                )
            )

    def _describe(self, entry: "RomsBuildEntry") -> RomsBuildPin:
        """Describe a cache entry as the run's pin, from the entry's own record.

        The build identity the pin is for is the name of its pin file: a submit's
        staging directory, which the identity reads, is gone once the entry is
        published.

        Parameters
        ----------
        entry : RomsBuildEntry
            The cache entry.

        Returns
        -------
        RomsBuildPin
            The pin, stamped now, naming this step and its fresh-build request.

        Raises
        ------
        ValueError
            If the entry's build record is missing or holds no build key,
            SHA-256 or namelist schema.
        """
        with entry_locked(entry.path):
            record = read_build_record(entry.build_dir / BUILD_RECORD_NAME)
        if record is None:
            raise ValueError(
                f"the build cache entry {entry.path} has no readable record"
            )
        build_key = record.get(BUILD_KEY_ENTRY)
        exe_sha256 = record.get(EXE_SHA256_ENTRY)
        schema = record.get("namelist_schema")
        if not (
            isinstance(build_key, dict)
            and isinstance(exe_sha256, str)
            and isinstance(schema, str)
        ):
            raise ValueError(f"the build record of {entry.path} cannot be pinned")
        return RomsBuildPin.new(
            identity_digest=self.file.stem,
            cache_digest=entry.path.name,
            exe_sha256=exe_sha256,
            build_key=build_key,
            namelist_schema=schema,
            step=self.step,
            rebuild_request=self.reuse.rebuild_request,
        )
