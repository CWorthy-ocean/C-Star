import contextlib
import datetime as dt
import os
import re
import shutil
import tempfile
from abc import ABC
from collections.abc import Callable, Generator, Mapping, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar, Final, TypeVar

from cstar.base.input_dataset import InputDataset
from cstar.base.utils import (
    _list_to_concise_str,
    coerce_datetime,
    lazy_import,
    min_padded_index,
    min_padded_indices,
    netcdf_format,
)
from cstar.io.constants import FileEncoding, SourceClassification
from cstar.io.source_data import SourceData, SourceDataCollection
from cstar.io.staged_data import StagedDataCollection, StagedFile

if TYPE_CHECKING:
    import xarray as xr

roms_tools = lazy_import("roms_tools")


class ROMSPartitioning:
    """Describes a partitioning of a ROMS input dataset into a grid of subdomains.

    This object stores the number of partitions along the xi and eta dimensions,
    along with the list of corresponding file paths. It supports indexing and
    length queries like a sequence.

    Parameters
    ----------
    np_xi : int
        Number of partitions along the xi (longitude-like) axis.
    np_eta : int
        Number of partitions along the eta (latitude-like) axis.
    files : list of Path
        List of paths to partitioned NetCDF files. The expected length is
        `np_xi * np_eta`, and the order should be consistent with the ROMS
        partitioning convention.

    Attributes
    ----------
    np_xi : int
        Number of xi-direction partitions.
    np_eta : int
        Number of eta-direction partitions.
    files : list of Path
        Paths to the partitioned files.
    """

    SUFFIX_FMT: ClassVar[str] = ".{0}.nc"

    def __init__(self, np_xi: int, np_eta: int, files: list[Path]) -> None:
        self.np_xi = np_xi
        self.np_eta = np_eta
        self.files = files

    def __repr__(self) -> str:
        return f"{self.__class__.__name__}(np_xi={self.np_xi}, np_eta={self.np_eta}, files={_list_to_concise_str(self.files, pad=43)})"

    def __len__(self) -> int:
        return len(self.files)

    @classmethod
    def suffix(cls, i: int, num_partitions: int) -> str:
        """Return a minimally padded suffix."""
        padded_idx = min_padded_index(i, num_partitions)
        return cls.SUFFIX_FMT.format(padded_idx)

    @classmethod
    def suffixes(cls, num_partitions: int) -> Generator[str, None, None]:
        """Return an iterator producing all minimally padded suffixes
        for a given partitition size.
        """
        for padded_idx in min_padded_indices(num_partitions):
            yield cls.SUFFIX_FMT.format(padded_idx)


_ROMS_TIME_LONG_NAME_RE = re.compile(r"Time since (\d{4})/(\d{2})/(\d{2})")
_ROMS_TOOLS_TIME_LONG_NAME_RE = re.compile(
    r"relative time: (?:days|seconds) since (.+)"
)


@dataclass(frozen=True)
class RecordedReferenceDate:
    """A model reference date read from a file, together with whether the
    file's time axis is cyclic (a roms-tools climatology).

    ROMS treats a time axis as cyclic when its time variable carries a
    ``cycle_length`` attribute. roms-tools writes each record of a
    climatology file as a day-of-year offset from Jan 1, less the same
    offset for ``model_reference_date`` -- so for a cyclic file the
    calendar *year* of the reference date is arbitrary noise: only its
    offset from Jan 1 of its own year survives into the record values.
    """

    date: dt.datetime
    """The reference date recorded in the file."""
    cyclic: bool
    """Whether the file's time axis is cyclic (a roms-tools climatology)."""

    def aligns_with(self, reference_date: dt.datetime) -> bool:
        """Check this recorded date against a simulation's namelist reference date.

        A non-cyclic file's date must match exactly. A cyclic file's records
        only encode an offset from Jan 1 of the reference date's own year
        (see class docstring), so only that offset has to match -- e.g. a
        climatology recorded against 2000-01-01 aligns with a namelist
        reference date of 1995-01-01, but not with 2000-07-01.

        Parameters
        ----------
        reference_date : datetime
            The namelist reference date to compare against.

        Returns
        -------
        bool
        """
        if not self.cyclic:
            return self.date == reference_date
        this_offset = self.date - dt.datetime(self.date.year, 1, 1)
        other_offset = reference_date - dt.datetime(reference_date.year, 1, 1)
        return this_offset == other_offset


def read_model_reference_date(path: Path) -> RecordedReferenceDate | None:
    """Read a file's model reference date (the calendar origin ROMS time values
    are relative to), if recorded.

    ucla-roms reads input time values raw and never adjusts them for a file's
    reference date -- the namelist ``reference_date`` alone defines the
    calendar. Files record their own reference date in one of these ways (the
    global attribute takes precedence):

    1. roms-tools-generated files carry it as the global attribute
       ``model_reference_date``, written as ``str(datetime)``, e.g.
       ``"1995-01-01 00:00:00"``.
    2. ROMS-written files (restarts, and parent-extracted boundary files from
       ucla-roms versions that label them correctly) instead label a time variable
       (``ocean_time``, ``bry_time``, or ``<name>_time``) with a
       ``long_name`` of the exact form ``Time since YYYY/MM/DD``, e.g.
       ``Time since 1995/01/01``.
    3. roms-tools also labels each time variable ``relative time: days since
       <date>`` (or ``seconds since``); this is the only record in files that
       lack the global attribute, e.g. roms-tools river forcing.

    Older ucla-roms extraction files write a hardcoded ``"Time since 2000"``
    (no month/day) regardless of the namelist -- that label is deliberately not
    matched here, since it does not reliably identify the date.

    Whether the file is a cyclic (climatological) roms-tools forcing file is
    read in the same pass, from the global attribute ``climatology`` (written
    as the string ``"True"``) or the presence of a ``cycle_length`` attribute
    on any variable -- see `RecordedReferenceDate`.

    Parameters
    ----------
    path : Path
        The netCDF file to inspect.

    Returns
    -------
    RecordedReferenceDate or None
        The file's model reference date and cyclic flag, or None if no
        reference date is recorded.
    """
    # Lazy import: only needed when this check runs
    import xarray as xr

    with xr.open_dataset(path, decode_times=False) as ds:
        return recorded_reference_date(ds)


def is_cyclic(ds: "xr.Dataset") -> bool:
    """Whether an open dataset is a cyclic (climatological) roms-tools forcing file.

    True when the global attribute ``climatology`` is the string ``"True"`` or
    any variable carries a ``cycle_length`` attribute. Only attributes are read.
    """
    return str(ds.attrs.get("climatology", "")).strip().casefold() == "true" or any(
        "cycle_length" in var.attrs for var in ds.variables.values()
    )


def recorded_reference_date(ds: "xr.Dataset") -> RecordedReferenceDate | None:
    """Read the model reference date recorded in an open dataset's attributes.

    See `read_model_reference_date` for where files record it. Only attributes
    are read, never variable data.

    Parameters
    ----------
    ds : xr.Dataset
        The open dataset to inspect.

    Returns
    -------
    RecordedReferenceDate or None
    """
    cyclic = is_cyclic(ds)

    if (raw := ds.attrs.get("model_reference_date")) is not None:
        try:
            return RecordedReferenceDate(
                date=dt.datetime.fromisoformat(str(raw).strip()), cyclic=cyclic
            )
        except ValueError:
            pass

    for name, var in ds.variables.items():
        if name != "ocean_time" and not str(name).endswith("_time"):
            continue
        long_name = str(var.attrs.get("long_name", "")).strip()
        try:
            if match := _ROMS_TIME_LONG_NAME_RE.fullmatch(long_name):
                year, month, day = map(int, match.groups())
                date = dt.datetime(year, month, day)
            elif match := _ROMS_TOOLS_TIME_LONG_NAME_RE.fullmatch(long_name):
                date = dt.datetime.fromisoformat(match.group(1).strip())
            else:
                continue
        except ValueError:
            continue
        return RecordedReferenceDate(date=date, cyclic=cyclic)

    return None


SECONDS_PER_DAY: Final = 86400.0
"""Seconds in a day, the factor between ROMS output times and forcing times."""


def days_per_unit(units: object) -> float | None:
    """Days in one unit of a time variable's ``units`` attribute, by ucla-roms's own
    rule (``time_scale_to_days`` in ``src/roms_read_write.F90``): after leading
    blanks, a case-sensitive prefix ``second`` is 1/86400, ``hour`` is 1/24 and
    ``day`` is 1. None for any other value or none, on which ROMS stops.
    """
    text = "" if units is None else str(units).lstrip()
    for prefix, days in (
        ("second", 1.0 / SECONDS_PER_DAY),
        ("hour", 1.0 / 24.0),
        ("day", 1.0),
    ):
        if text.startswith(prefix):
            return days
    return None


@dataclass(frozen=True)
class TimeAxis:
    """The records of one time variable of a netCDF file, with the file's
    recorded model reference date.
    """

    values: tuple[float, ...]
    """The record values as stored (ROMS forcing times are days since the
    reference date), without fill values."""
    reference: RecordedReferenceDate | None
    """The reference date the file records, if any (see `read_model_reference_date`)."""
    units: str | None = None
    """The variable's ``units`` attribute, if it has one."""

    def in_days(self) -> "TimeAxis":
        """The axis with its values in days, converted from its ``units``.

        For a variable ROMS reads in seconds, hours or days by its units, such as the
        ``ocean_time`` of saved physics, rather than always in days.

        Raises
        ------
        ValueError
            If ROMS does not read the units (see `days_per_unit`).
        """
        factor = days_per_unit(self.units)
        if factor is None:
            msg = f"its units {self.units!r} are not seconds, hours or days"
            raise ValueError(msg)
        return replace(self, values=tuple(v * factor for v in self.values), units="day")


def read_time_axis(path: Path, variable: str) -> TimeAxis | None:
    """Read one time variable of the netCDF file at `path` and the reference
    date the file records, in one open.

    Only the header and `variable` are read, never the data variables, so the
    cost does not grow with the size of the file's fields.

    Parameters
    ----------
    path : Path
        The netCDF file to read.
    variable : str
        The name of the 1-D time variable, e.g. `bry_time`.

    Returns
    -------
    TimeAxis or None
        The variable's records and the file's reference date, or None if the
        file has no variable named `variable`.
    """
    # Lazy import: only needed when this check runs
    import numpy as np
    import xarray as xr

    # values stay raw numbers (no time decoding); a `_FillValue` record is
    # masked to NaN and dropped below
    with xr.open_dataset(
        path,
        decode_times=False,
        decode_timedelta=False,
        create_default_indexes=False,
    ) as ds:
        if variable not in ds.variables:
            return None
        raw = np.asarray(ds.variables[variable].values, dtype=float).ravel()
        return TimeAxis(
            values=tuple(float(v) for v in raw[np.isfinite(raw)]),
            reference=recorded_reference_date(ds),
            units=(
                None
                if (units := ds.variables[variable].attrs.get("units")) is None
                else str(units)
            ),
        )


R = TypeVar("R")


def first_piece_with_records(
    pieces: Sequence[Path],
    read: Callable[[Path], R | None],
    has_records: Callable[[R], bool],
    preferred: int | None = None,
) -> tuple[R | None, int | None, bool]:
    """Read the pieces of a partitioned file until one holds records.

    Every piece of a partitioned ROMS file carries the same records, except that
    a rank without points of a boundary extraction writes none. So the piece at
    `preferred` (the one that held records last time) is read first, then the
    others in order, stopping at the first result `has_records` accepts.

    Parameters
    ----------
    pieces : Sequence[Path]
        The pieces in partition order.
    read : Callable[[Path], R | None]
        Reads one piece; None if the piece lacks what is read.
    has_records : Callable[[R], bool]
        Whether a read result holds records.
    preferred : int or None
        The index into `pieces` to try first.

    Returns
    -------
    tuple[R | None, int | None, bool]
        The accepted result and its index (None, None if no piece holds
        records), and whether any piece returned a non-None result.
    """
    order = list(range(len(pieces)))
    if preferred is not None and 0 <= preferred < len(pieces):
        order.remove(preferred)
        order.insert(0, preferred)
    any_read = False
    for i in order:
        if (result := read(pieces[i])) is None:
            continue
        any_read = True
        if has_records(result):
            return result, i, True
    return None, None, any_read


class ROMSInputDataset(InputDataset, ABC):
    """Describes spatiotemporal data needed to run a unique instance of a ROMS model
    simulation.
    """

    partitionable: bool = True
    """Set to False if the input dataset should not be partitioned."""
    label: ClassVar[str] = "input"
    """What this kind of dataset is called in log and error messages."""

    @classmethod
    def units_time_name(cls, offline_time_name: str) -> str | None:
        """The time variable ROMS reads this kind of dataset against by its
        ``units`` (seconds, hours or days), rather than against a forcing time
        variable in days.

        None for the forcing datasets, which are windowed and checked on their own
        forcing times. The inputs of an offline run have time variables the
        forcing-window logic otherwise ignores, so they name them here.

        Parameters
        ----------
        offline_time_name : str
            The namelist's ``offline_settings.offline_time_name``, the time
            variable of the saved physics.
        """
        return None

    def __init__(
        self,
        location: str,
        file_hash: str | None = None,
        start_date: str | dt.datetime | None = None,
        end_date: str | dt.datetime | None = None,
        source_np_xi: int | None = None,
        source_np_eta: int | None = None,
    ) -> None:
        self.start_date = coerce_datetime(start_date) if start_date else None
        self.end_date = coerce_datetime(end_date) if end_date else None

        self.source_np_xi = source_np_xi
        self.source_np_eta = source_np_eta
        self.partitioning: ROMSPartitioning | None = None
        self.source = SourceData(location=location, identifier=file_hash)

        if self.source_partitioning:
            if file_hash:
                msg = "Cannot use hash verification with partitioned source files"
                raise NotImplementedError(msg)

            if self.source_np_eta is None or self.source_np_xi is None:
                rte = RuntimeError("Partitioning requires non-null partition size")
                rte.add_note(f"{self.source_np_eta=}")
                rte.add_note(f"{self.source_np_xi=}")
                raise rte

            n_source_partitions = self.source_np_xi * self.source_np_eta  # type: ignore[operator]

            suffixes = ROMSPartitioning.suffixes(n_source_partitions)
            suffix0 = ROMSPartitioning.suffix(0, n_source_partitions)

            locations = [location.replace(suffix0, suffix) for suffix in suffixes]

            self.partitioned_source = SourceDataCollection.from_locations(locations)
            # muting the linter because we only enter this block if np_xi and np_eta are not None
            self.partitioning = ROMSPartitioning(
                np_xi=self.source_np_xi,  # type: ignore[arg-type]
                np_eta=self.source_np_eta,  # type: ignore[arg-type]
                files=[Path(p) for p in self.partitioned_source.locations],
            )
        self._working_copy = None
        self.validate()

    def validate(self) -> None:
        """Reject text sources (e.g. a roms-tools YAML): ROMS input datasets must
        point directly at netCDF files, and C-Star no longer generates them from
        YAML. Rejected up front rather than failing later with an opaque error.
        Empty local files are also rejected, with their own message.

        Raises
        ------
        ValueError
            If the source is an empty (0 byte) local file, e.g. left by an
            interrupted or failed write.
        TypeError
            If the source is classified as text (e.g. a roms-tools YAML).
        """
        classification = self.source.classification
        location = Path(self.source.location)
        # An empty file is classified as text, so check for it first to avoid
        # the misleading "text file" message below. Remote sources aren't sized.
        if (
            classification
            in (
                SourceClassification.LOCAL_TEXT_FILE,
                SourceClassification.LOCAL_BINARY_FILE,
            )
            and location.is_file()
            and location.stat().st_size == 0
        ):
            msg = (
                f"{self.__class__.__name__} source {self.source.location} is "
                "empty (0 bytes), likely left by an interrupted or failed "
                "write; regenerate it."
            )
            raise ValueError(msg)

        if classification.value.file_encoding == FileEncoding.TEXT:
            msg = (
                f"{self.__class__.__name__} requires a netCDF source, but "
                f"{self.source.location} is a text file (e.g. a roms-tools "
                "YAML). C-Star no longer generates input datasets from "
                "roms-tools YAML files; generate the netCDF with roms-tools "
                "or forge and point the blueprint at it."
            )
            raise TypeError(msg)

    @property
    def source_partitioning(self) -> tuple[int, int] | None:
        if (self.source_np_xi is not None) and (self.source_np_eta is not None):
            return self.source_np_xi, self.source_np_eta
        return None

    def to_dict(self) -> dict[str, Any]:
        input_dataset_dict = super().to_dict()
        if self.source_partitioning is not None:
            input_dataset_dict["source_np_xi"] = self.source_np_xi
            input_dataset_dict["source_np_eta"] = self.source_np_eta
        return input_dataset_dict

    def partition(
        self, np_xi: int, np_eta: int, overwrite_existing_files: bool = False
    ) -> None:
        """Partition a netCDF dataset into tiles to run ROMS in parallel.

        Takes a local InputDataset and parallelisation parameters and uses
        roms-tools' partition_netcdf method to create multiple, smaller
        netCDF files, each of which corresponds to a processor used by ROMS.

        Parameters:
        -----------
        np_xi (int):
           The number of tiles in the x direction
        np_eta (int):
           The number of tiles in the y direction
        overwrite_existing_files (bool, optional):
           If `True` and this `ROMSInputDataset` has already been partitioned,
           the existing files will be overwritten

        Notes:
        ------
        - This method will only work on ROMSInputDataset instances corresponding
           to locally available files, i.e. ROMSInputDataset.get() has been called.
        - This method sets the ROMSInputDataset.partitioning attribute
        """
        if not self.partitionable:
            self.log.info(
                f"⏭️  {self.__class__.__name__} does not need to be partitioned, skipping"
            )
            return

        # Helper functions
        def validate_partitioning_request() -> bool:
            """Helper function to skip, raise, or proceed with partitioning request."""
            if (self.partitioning is not None) and (not overwrite_existing_files):
                if (
                    self.partitioning.np_xi == np_xi
                    and self.partitioning.np_eta == np_eta
                ):
                    msg = f"⏭️  {self.__class__.__name__} already partitioned, skipping"
                    self.log.info(msg)
                    return False

                msg = (
                    f"The file has already been partitioned into a different arrangement "
                    f"({self.partitioning.np_xi},{self.partitioning.np_eta}). "
                    "To overwrite these files, try again with overwrite_existing_files=True"
                )
                raise FileExistsError(msg)

            if not self.exists_locally:
                msg = (
                    f"local path(s) to InputDataset \n {self._local}, "
                    "refers to a non-existent file(s)"
                    "\n call InputDataset.get() and try again."
                )
                raise ValueError(msg)
            return True

        def partition_files(files: list[Path]) -> list[Path]:
            """Helper function that wraps the actual roms_tools.partition_netcdf
            call.
            """
            new_parted_files: list[Path] = []

            include_coarse_dims = True

            for idfile in files:
                msg = f"Partitioning {idfile} into ({np_xi},{np_eta})"
                self.log.info(msg)

                try:
                    result = roms_tools.partition_netcdf(
                        idfile,
                        np_xi=np_xi,
                        np_eta=np_eta,
                        include_coarse_dims=include_coarse_dims,
                    )

                except Exception as e:
                    msg = (
                        f"Encountered error partitioning {idfile} with coarse dims; "
                        f"retrying without coarse dims. Exception: {e}"
                    )
                    self.log.warning(msg)
                    include_coarse_dims = False
                    try:
                        result = roms_tools.partition_netcdf(
                            idfile,
                            np_xi=np_xi,
                            np_eta=np_eta,
                            include_coarse_dims=include_coarse_dims,
                        )
                    except Exception as e:
                        self.log.exception(
                            "Still encountered error during partitioning; aborting."
                        )
                        raise

                new_parted_files.extend(result)

            return [f.resolve() for f in new_parted_files]

        def refuse_files_outside(files: list[Path], working_dirs: set[Path]) -> None:
            """Raise before anything moves if a file to replace is not one
            C-Star wrote beside the working copy (e.g. a source file).
            """
            outside = [f for f in files if f.parent.resolve() not in working_dirs]
            if outside:
                msg = (
                    f"Cannot overwrite the partitioned files of "
                    f"{self.__class__.__name__}: {outside} lie outside its "
                    f"working directory {sorted(working_dirs)}. C-Star only "
                    "replaces files it wrote there."
                )
                raise ValueError(msg)

        # Main logic:
        if self.source_partitioning:
            # The pieces came partitioned from the source and are staged as
            # they are: never re-partition them or touch the files behind them.
            if self.source_partitioning == (np_xi, np_eta):
                self.log.info(
                    f"⏭️  {self.__class__.__name__} is partitioned at source, skipping"
                )
                return
            msg = (
                f"{self.__class__.__name__} is partitioned at source into "
                f"{self.source_partitioning} and cannot be re-partitioned into "
                f"({np_xi},{np_eta}). Provide an unpartitioned source instead."
            )
            raise FileExistsError(msg)

        if not validate_partitioning_request():
            return

        id_files_to_partition = self._working_copy_files()
        existing_files = self.partitioning.files if self.partitioning else []
        if existing_files:
            refuse_files_outside(
                existing_files, {f.parent.resolve() for f in id_files_to_partition}
            )

        # Move the old pieces aside (the paths themselves, never a symlink's
        # target), and put back whatever moved if anything below fails. The
        # backup sits beside the pieces and each move is a rename on one
        # filesystem, so a piece is either fully moved or untouched: a copy
        # that died partway could otherwise overwrite an intact original on
        # restore. The backup is deleted only once nothing in it is still needed.
        backup_dirs = {
            parent: Path(
                tempfile.mkdtemp(dir=parent, prefix=".cstar-partition-backup-")
            )
            for parent in dict.fromkeys(f.parent for f in existing_files)
        }
        # Each pair is recorded before its rename, so an interrupt landing just
        # after the rename cannot leave a moved piece unrecorded.
        planned: list[tuple[Path, Path]] = []
        try:
            for f in existing_files:
                backup = backup_dirs[f.parent] / f.name
                planned.append((f, backup))
                f.rename(backup)

            new_files = partition_files(id_files_to_partition)
            self._update_partitioning_attribute(
                parted_files=new_files, new_np_xi=np_xi, new_np_eta=np_eta
            )
        except BaseException as e:
            unrestored: list[Path] = []
            for f, backup in planned:
                # lexists: a symlinked piece counts even if its target is gone.
                if not os.path.lexists(backup):
                    continue  # the rename never happened
                try:
                    backup.rename(f)
                except OSError:
                    unrestored.append(f)
            # rmdir only removes empty dirs: never delete a piece not restored.
            for d in backup_dirs.values():
                with contextlib.suppress(OSError):
                    d.rmdir()
            kept = sorted(d for d in backup_dirs.values() if d.exists())
            if kept:
                self.log.error(
                    f"Could not restore {unrestored}; their previous pieces "
                    f"are kept in {kept}"
                )
                e.add_note(f"Previous pieces of {unrestored} are kept in {kept}")
            elif planned:
                self.log.error("Partitioning failed - restored the previous files")
            raise
        for d in backup_dirs.values():
            shutil.rmtree(d, ignore_errors=True)

    def get(self, local_dir: str | Path, name: str = "") -> None:
        """Obtain and stage this ROMSInputDataset, making it locally available to C-Star.

        This method updates the `ROMSInputDataset.working_copy` attribute.

        Parameters:
        -----------
        local_dir (str or Path):
            Directory to save the dataset files.
        name (str):
            The file name to stage under; empty means the source's own name.
            A partitioned source is staged by its pieces' own names.

        Raises:
        -------
        ValueError
            If `name` is given for a partitioned source.
        """
        # Ensure we're working with a Path object
        local_dir = Path(local_dir).expanduser().resolve()
        local_dir.mkdir(parents=True, exist_ok=True)

        # partitioned source
        if self.source_partitioning:
            self._refuse_name(name)
            self._get_from_partitioned_source(local_dir)

        # regular (netCDF) source
        else:
            super().get(local_dir=local_dir, name=name)

    def attach(self, local_dir: str | Path, name: str = "") -> None:
        """Adopt an existing, already-staged copy of this ROMSInputDataset.

        Counterpart of `get()`: instead of (re-)staging the file(s), this
        verifies that they are already present at `local_dir` (e.g. staged by
        a previous, interrupted attempt) and builds `working_copy` from them.

        Parameters:
        -----------
        local_dir (str or Path):
            Directory in which the dataset files are expected to already exist.
        name (str):
            The file name it was staged under; empty means the source's own name.

        Raises:
        -------
        FileNotFoundError
            If any expected file is missing. Lists every missing path.
        ValueError
            If `name` is given for a partitioned source.
        """
        local_dir = Path(local_dir).expanduser().resolve()

        if self.source_partitioning:
            self._refuse_name(name)
            expected = [local_dir / s.basename for s in self.partitioned_source.sources]
            missing = [p for p in expected if not p.exists()]
            if missing:
                raise FileNotFoundError(
                    f"Cannot attach {self.__class__.__name__}: expected partitioned "
                    f"source file(s) not found: {missing}"
                )
            self._working_copy = StagedDataCollection(
                StagedFile(s, p)
                for s, p in zip(self.partitioned_source.sources, expected)
            )
            self._point_partitioning_at_working_copy()
        else:
            super().attach(local_dir, name=name)

    def _refuse_name(self, name: str) -> None:
        """Raise if a file name was given for a partitioned source."""
        if name:
            msg = (
                f"Cannot stage a partitioned {self.__class__.__name__} under "
                f"{name!r}: its pieces are staged by their own names."
            )
            raise ValueError(msg)

    def _working_copy_files(self) -> list[Path]:
        """Return the file(s) that make up this dataset's current working copy.

        Used by both `partition()` and `attach_partitions()` to obtain a flat
        list of paths to operate on, regardless of whether the dataset is
        backed by a single `StagedFile` or a `StagedDataCollection`.
        """
        if not self.working_copy:
            return []
        if isinstance(self.working_copy, StagedDataCollection):
            # if single InputDataset corresponds to many files, check they're colocated
            if not all(
                d.parent == self.working_copy.common_parent
                for d in self.working_copy.paths
            ):
                msg = f"A single input dataset exists in multiple directories: {self.working_copy.paths}."
                raise ValueError(msg)
            # If they are, we want to treat them all together
            return self.working_copy.paths

        return [self.working_copy.path]

    def attach_partitions(self, np_xi: int, np_eta: int) -> None:
        """Adopt existing partitioned pieces of this dataset's working copy.

        Counterpart of `partition()`: instead of invoking roms-tools to create
        partitioned pieces, this verifies that every expected
        `<stem>.<index>.nc` piece is already present beside each working-copy
        file (e.g. from a previous, interrupted attempt) and sets
        `partitioning` accordingly.

        Parameters:
        -----------
        np_xi (int):
           The number of tiles in the x direction
        np_eta (int):
           The number of tiles in the y direction

        Raises:
        -------
        ValueError
            If this dataset has no working copy (call `get()` or `attach()` first).
        FileNotFoundError
            If any expected partitioned piece is missing. Lists every missing path.
        """
        if (not self.partitionable) or self.source_partitioning:
            self.log.debug(
                f"⏭️  {self.__class__.__name__} does not need to be partitioned, "
                "skipping attach_partitions"
            )
            return

        if not self.working_copy:
            msg = (
                f"local path(s) to InputDataset \n {self._local}, "
                "refers to a non-existent file(s)"
                "\n call ROMSInputDataset.get() or .attach() and try again."
            )
            raise ValueError(msg)

        n_partitions = np_xi * np_eta
        pieces: list[Path] = []
        missing: list[Path] = []
        for f in self._working_copy_files():
            for i in range(n_partitions):
                piece = Path(
                    f"{f.with_suffix('')}{ROMSPartitioning.suffix(i, n_partitions)}"
                ).resolve()
                pieces.append(piece)
                if not piece.exists():
                    missing.append(piece)

        if missing:
            raise FileNotFoundError(
                f"Cannot attach partitions for {self.__class__.__name__}: expected "
                f"partitioned file(s) not found: {missing}"
            )

        self._update_partitioning_attribute(
            new_np_xi=np_xi, new_np_eta=np_eta, parted_files=pieces
        )

    def _get_from_partitioned_source(self, local_dir: Path) -> None:
        """Stages partitioned source files, checking pre-existence individually."""
        # If some (or all) files exist, go through and check which ones (if any) to stage:
        if self.working_copy:
            for i, s in enumerate(self.partitioned_source):
                target_path = local_dir / s.basename
                if self.working_copy and self.working_copy[i].path == target_path:  # type: ignore[index]
                    msg = f"⏭️ {target_path} already exists, skipping."
                    self.log.info(msg)
                    continue

                self._working_copy.append(s.stage(local_dir))  # type: ignore[union-attr]
        else:
            # Otherwise stage them all:
            self._working_copy = self.partitioned_source.stage(local_dir)
        self._point_partitioning_at_working_copy()

    def _point_partitioning_at_working_copy(self) -> None:
        """Make `partitioning` list the staged pieces of a partitioned source,
        not the source locations, so ROMS reads the staged copies.
        """
        if self.partitioning is None or not self.working_copy:
            return
        self._update_partitioning_attribute(
            new_np_xi=self.partitioning.np_xi,
            new_np_eta=self.partitioning.np_eta,
            parted_files=self._working_copy_files(),
        )

    def _update_partitioning_attribute(
        self, new_np_xi: int, new_np_eta: int, parted_files: list[Path]
    ) -> None:
        self.partitioning = ROMSPartitioning(
            np_xi=new_np_xi, np_eta=new_np_eta, files=parted_files
        )

    @property
    def path_for_roms(self) -> list[Path]:
        """Returns a list of Paths corresponding to this ROMSInputDataset that can be
        read by ROMS.

        Useful in the case of partitioned
        source files, where the `working_copy` lists individual partitioned files
        e.g., `my_grid.0.nc`, `my_grid.1.nc`, etc., but ROMS
        expects to see `my_grid.nc`
        """
        if self.partitioning is not None:
            ndigits = len(str(self.partitioning.np_xi * self.partitioning.np_eta - 1))
            zero_str = "." + "0" * ndigits + ".nc"
            zero_files = [f for f in self.partitioning.files if zero_str in str(f)]
            return [Path(str(f).replace(zero_str, ".nc")) for f in zero_files]

        msg = (
            "ROMS requires files to be partitioned for use. "
            "Call ROMSInputDataset.partition() or ROMSSimulation.pre_run() "
            "and try again"
        )
        raise FileNotFoundError(msg)

    @property
    def path_for_roms_unpartitioned(self) -> list[Path]:
        """Returns a list of Paths to the unpartitioned (joined) files of this
        ROMSInputDataset.

        When ROMS is built with ParallelIO (`use_pio`), it reads the joined files
        staged by `get()` directly, without partitioning.

        Raises
        ------
        ValueError
            If this dataset was staged from an already-partitioned source, which
            has no local joined file for ROMS to read.
        """
        if self.source_partitioning:
            msg = (
                f"{self.__class__.__name__} was staged from a partitioned source, "
                "but ROMS with ParallelIO (use_pio) reads unpartitioned files. "
                "Provide an unpartitioned source for this dataset "
                "(`partitioned: false` in the blueprint) and try again."
            )
            raise ValueError(msg)

        if not self.working_copy:
            return []
        if isinstance(self.working_copy, StagedDataCollection):
            return list(self.working_copy.paths)
        return [self.working_copy.path]

    def check_nc_pio_compatible(self) -> list[str]:
        """Check this dataset's files for properties ROMS with ParallelIO cannot read.

        ROMS with `use_pio` reads inputs through PnetCDF, which requires classic-format
        files (CDF-1/2/5, e.g. netCDF-4/HDF5 files are unreadable). Additionally, PIO
        only supports 64-bit and unsigned variable types when built against a
        parallel-enabled netCDF-C library, which is not available in all environments
        (e.g. conda), so these types are also rejected.

        Every file in `path_for_roms_unpartitioned` is checked.

        Returns
        -------
        list of str
            A description of each problem found; empty if all files are compatible.
        """
        # Lazy import: only needed on the use_pio path
        import xarray as xr

        problems = []

        for path in self.path_for_roms_unpartitioned:
            fmt = netcdf_format(path)
            if not fmt.is_classic:
                problems.append(
                    f"{path}: not a classic-format netCDF file (detected: {fmt}). "
                    "Rewrite it in CDF-5 format, e.g. with 'nccopy -k cdf5' or "
                    "xarray's to_netcdf(format='NETCDF3_64BIT_DATA'). If 'cstar run "
                    "compress' rewrote it, the original may still be in that run's "
                    "uncompressed_originals/ directory."
                )
                continue

            with xr.open_dataset(path, decode_times=False) as ds:
                for name, var in ds.variables.items():
                    if var.dtype.name.startswith(("int64", "uint")):
                        problems.append(
                            f"{path}: variable {name!r} has dtype '{var.dtype}', which "
                            "ParallelIO cannot read on all systems. Cast it to a signed "
                            "32-bit integer or a float type."
                        )
        return problems

    def read_model_reference_date(self) -> RecordedReferenceDate | None:
        """Read this dataset's model reference date from its first staged file.

        Only the first file of `working_copy` is read: all files backing a
        single dataset come from one generator run and share the same
        reference date, so reading more would only add HPC filesystem cost
        without a chance of a different answer.

        Returns
        -------
        RecordedReferenceDate or None
            The dataset's model reference date and cyclic flag, or None if it
            has no working copy or the file records no reference date.
        """
        files = self._working_copy_files()
        return read_model_reference_date(files[0]) if files else None


class ROMSModelGrid(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for model grid files."""


class ROMSInitialConditions(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for model initial condition
    files.
    """


class ROMSTidalForcing(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for model tidal forcing files."""

    label: ClassVar[str] = "tidal forcing"
    """What this dataset is called in log and error messages."""


class ROMSBoundaryForcing(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for model boundary condition
    files.
    """

    label: ClassVar[str] = "boundary forcing"
    """What this dataset is called in log and error messages."""


class ROMSSurfaceForcing(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for model surface forcing
    files.
    """

    label: ClassVar[str] = "surface forcing"
    """What this dataset is called in log and error messages."""


CARBONATE_SENSITIVITY_VARIABLES: Final[tuple[str, ...]] = (
    "ddic_dco2",
    "ddic_dalk",
    "ddic_dco2_time",
    "ddic_dalk_time",
)
"""Variables a CDR-LiTE build reads from its carbonate sensitivity forcing
files: the sensitivities of the air-sea CO2 flux to DIC (beta) and ALK (eta),
each with its time variable (days since the reference date).
"""

CARBONATE_SENSITIVITY_REMEDY: Final[str] = (
    "_cdrgas files written by ucla-roms 0.9.1 and earlier carry only ocean_time "
    "and cannot be read as forcing; regenerate them with a ucla-roms release "
    "that writes the forcing time variables."
)
"""Advice appended when carbonate sensitivity files lack the variables ROMS reads."""


def missing_carbonate_sensitivity_variables(path: Path) -> list[str]:
    """Return the names in `CARBONATE_SENSITIVITY_VARIABLES` absent from the
    netCDF file at `path` (a header read; no data is loaded).

    Shared by the ROMS-side dataset check and Forge's staging step so the
    required-variable rule lives in one place.
    """
    # Lazy import: only needed when this check runs
    import xarray as xr

    with xr.open_dataset(path, decode_times=False) as ds:
        return [
            name for name in CARBONATE_SENSITIVITY_VARIABLES if name not in ds.variables
        ]


def netcdf_dimension_size(path: Path, dimension: str) -> int | None:
    """Return the size of dimension `dimension` of the netCDF file at `path`, or
    None if the file has no such dimension (a header read; no data is loaded).
    """
    # Lazy import: only needed when this check runs
    import xarray as xr

    with xr.open_dataset(
        path, decode_cf=False, decode_times=False, create_default_indexes=False
    ) as ds:
        return ds.sizes.get(dimension)


def netcdf_variable_names(path: Path) -> set[str]:
    """Return the names of the variables of the netCDF file at `path` (a header
    read; no data is loaded).
    """
    # Lazy import: only needed when this check runs
    import xarray as xr

    with xr.open_dataset(
        path, decode_cf=False, decode_times=False, create_default_indexes=False
    ) as ds:
        return {str(name) for name in ds.variables}


@dataclass(frozen=True)
class NetcdfHeader:
    """What a netCDF file's header says; no data is read."""

    attributes: Mapping[str, Any]
    """The global attributes."""
    variables: Mapping[str, Mapping[str, Any]]
    """The attributes of each variable, by name."""


def read_netcdf_header(path: Path) -> NetcdfHeader:
    """Read the header of the netCDF file at `path`: its global attributes and the
    attributes of each variable (never a data variable).
    """
    # Lazy import: only needed when this check runs
    import xarray as xr

    with xr.open_dataset(
        path, decode_cf=False, decode_times=False, create_default_indexes=False
    ) as ds:
        return NetcdfHeader(
            attributes=dict(ds.attrs),
            variables={str(n): dict(v.attrs) for n, v in ds.variables.items()},
        )


class ROMSCarbonateSensitivity(ROMSInputDataset):
    """Carbonate sensitivity forcing for a CDR-LiTE (ucla-roms >= 0.9.0) build.

    Surface fields read through the generic `frcfiles` list when the build does
    not compute them online -- typically the `_cdrgas` output of an earlier
    UCLA-ROMS run with MARBL.
    """

    label: ClassVar[str] = "carbonate sensitivity"
    """What this dataset is called in log and error messages."""


class ROMSOfflinePhysics(ROMSInputDataset):
    """The saved physics of an offline run (ucla-roms offline branch).

    The history or average output of an earlier run on the same grid, read by name
    through the generic `frcfiles` list. Partitioning a joined file here costs time
    in proportion to its size; list pre-partitioned sources (`source_np_xi`,
    `source_np_eta`) to avoid it.
    """

    label: ClassVar[str] = "offline physics"
    """What this dataset is called in log and error messages."""

    @classmethod
    def units_time_name(cls, offline_time_name: str) -> str | None:
        """ROMS finds the records on `offline_settings.offline_time_name`."""
        return offline_time_name


OFFLINE_FLUX_COR_TIME_VARIABLE: Final = "cor_time"
"""The time variable of a flux-correction file, which ROMS reads by its ``units``."""

OFFLINE_FLUX_COR_VARIABLES: Final = (
    "du_cor0",
    "du_cor1",
    "du_cor2",
    "dv_cor0",
    "dv_cor1",
    "dv_cor2",
)
"""The correction fields a flux-correction file holds."""

FLUX_CORRECTION_FILENAME: Final = "flux_correction.nc"
"""The name of the correction file the `flux_correction` step writes into its
``output`` directory, which the `flux-correction-from` directive reads."""

FLUX_CORRECTION_ROLE: Final = "flux_correction"
"""The ``role`` the `flux_correction` step records its correction file under, as an
``analysis`` product. A role token of its own (as the carbonate model's are), not the
application's name, which `cstar.orchestration.models.Application` owns."""

OFFLINE_FLUX_COR_FLUX_FROM_ATTRIBUTE: Final = "flux_from"
"""The global attribute of a flux-correction file with the barotropic flux the run
reads it for: ``u`` (the vertical sum of u, v) or ``ubar``."""

OFFLINE_FLUX_COR_OPEN_SIDES_ATTRIBUTE: Final = "open_sides"
"""The global attribute of a flux-correction file with the open sides it was made
for: letters of ``WESN``, or ``none``."""

OFFLINE_FLUX_COR_RIVER_ATTRIBUTE: Final = "river_file"
"""The global attribute of a flux-correction file with the river file it subtracted
(a path), or ``none``."""

OFFLINE_FLUX_COR_DT_ATTRIBUTE: Final = "dt"
"""The global attribute of a flux-correction file with the time step (s) it was made for."""

OFFLINE_SWFLX_SOURCE_ATTRIBUTE: Final = "swflx_source"
"""The global attribute of a flux-correction file that says which rain minus
evaporation it was made for."""

OFFLINE_SWFLX_SOURCE_NONE: Final = "none"
"""`OFFLINE_SWFLX_SOURCE_ATTRIBUTE` for a correction made for P - E = 0."""

OFFLINE_SWFLX_SOURCE_SAVED_PREFIX: Final = "saved:"
"""Starts `OFFLINE_SWFLX_SOURCE_ATTRIBUTE` for a correction made with the saved swflx."""


OFFLINE_FLUX_COR_DT_TOLERANCE: Final = 1e-6
"""How far (s) the ``dt`` of a flux-correction file may differ from the run's; ROMS's."""

OFFLINE_FLUX_COR_STEP_TOLERANCE: Final = 1e-6
"""How far (in time steps) a ``cor_time`` record may lie from a whole number of steps
from the start of the run; ROMS's."""


class ROMSOfflineFluxCorrection(ROMSInputDataset):
    """The flux-correction file of an offline run (ucla-roms offline branch).

    Made by the flux-correction tool for the run's time step, start and physics:
    ``du_cor0`` to ``dv_cor2`` on ``cor_time``, read through the generic
    `frcfiles` list. ROMS reads exactly one such file; like the saved physics it
    is partitioned per rank.
    """

    label: ClassVar[str] = "offline flux correction"
    """What this dataset is called in log and error messages."""

    @classmethod
    def units_time_name(cls, offline_time_name: str) -> str | None:
        """ROMS finds the records on `cor_time`, whatever the saved physics' name."""
        return OFFLINE_FLUX_COR_TIME_VARIABLE


class ROMSRiverForcing(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for river forcing files."""

    label: ClassVar[str] = "river forcing"
    """What this dataset is called in log and error messages."""


class ROMSForcingCorrections(ROMSInputDataset):
    """ROMS forcing correction file, such as SW correction or restoring fields.

    These are used by older ROMS configurations, and included in C-Star to support them.
    """

    label: ClassVar[str] = "forcing correction"
    """What this dataset is called in log and error messages."""


class ROMSCdrForcing(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for CDR forcing files."""

    partitionable = False


class ROMSNestingInfo(ROMSInputDataset):
    """An implementation of the ROMSInputDataset class for nesting info files."""

    partitionable = False
