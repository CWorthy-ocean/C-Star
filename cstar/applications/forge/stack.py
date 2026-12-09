"""Compare the installed roms-tools with the version a Forge blueprint pins.

roms-tools is installed in the environment, not cloned and built per run, so C-Star
cannot switch to the version a blueprint names (``code.roms_tools.version``). It
checks the installed one against the pin instead: an exact match runs, a different
patch release of the same final major.minor runs with a warning, and anything else is
refused before any input is generated.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Final

from packaging.version import InvalidVersion, Version

from cstar.base.provenance import ROMS_TOOLS, package_version

if TYPE_CHECKING:
    from cstar.applications.forge.blueprint import ForgeBlueprint

PIN_COMMAND: Final[str] = "cstar blueprint pin"
"""The command that records the installed roms-tools version in a blueprint."""


class PinStatus(StrEnum):
    """How the installed roms-tools compares with a blueprint's pin."""

    MATCHED = "matched"
    """The installed version's public part equals the pin."""
    UNPINNED = "unpinned"
    """The blueprint pins no roms-tools version."""
    PATCH = "patch"
    """Both are final releases of the same major.minor; only the patch differs."""
    MISMATCH = "mismatch"
    """Any other difference, a pre-release or development build included."""
    NOT_INSTALLED = "not_installed"
    """The blueprint pins a version and roms-tools is not installed."""


REFUSING_STATUSES: Final[frozenset[PinStatus]] = frozenset(
    {PinStatus.MISMATCH, PinStatus.NOT_INSTALLED}
)
"""The outcomes that stop a run."""


def public_version(version: str) -> str:
    """Return the normalized public part of a PEP 440 version (no ``+local`` label).

    Parameters
    ----------
    version : str
        A PEP 440 version, such as ``5.5.1.dev3+gcb931baef``.

    Returns
    -------
    str
        The normalized public version, such as ``5.5.1.dev3``.

    Raises
    ------
    packaging.version.InvalidVersion
        If ``version`` is not a PEP 440 version.
    """
    return Version(version).public


def is_development_build(version: str) -> bool:
    """Whether ``version`` names a development build that cannot be reinstalled exactly.

    A ``.devN`` release or a ``+local`` label (setuptools_scm's commit and date
    suffix) marks a build from a checkout rather than a published release.

    Parameters
    ----------
    version : str
        A PEP 440 version.

    Returns
    -------
    bool
        True for a development build; False for a release or an unparsable string.
    """
    try:
        parsed = Version(version)
    except InvalidVersion:
        return False
    return parsed.is_devrelease or parsed.local is not None


def _major_minor(version: Version) -> tuple[int, int, int]:
    """Return ``(epoch, major, minor)``, padding a short release with zeros."""
    major, minor = (*version.release, 0, 0)[:2]
    return version.epoch, major, minor


def _is_final(version: Version) -> bool:
    """Whether ``version`` is a final release: no pre-release, dev or local part."""
    return not version.is_prerelease and version.local is None


def _install_hint(pinned: str) -> str:
    """Return how to install the pinned roms-tools."""
    if is_development_build(pinned):
        return f"install the roms-tools {pinned} development build it was pinned to"
    return f"conda install -c conda-forge roms-tools=={pinned}"


@dataclass(frozen=True)
class RomsToolsPinCheck:
    """The installed roms-tools compared with a blueprint's pin."""

    status: PinStatus
    pinned: str | None
    """The blueprint's pin, or None when it pins nothing."""
    installed: str | None
    """The installed version, or None when roms-tools is not installed."""

    @property
    def refuses(self) -> bool:
        """Whether this outcome stops a run."""
        return self.status in REFUSING_STATUSES

    def problem(self, blueprint_name: str) -> str | None:
        """Return the message that refuses the run, or None when the run may go ahead.

        Parameters
        ----------
        blueprint_name : str
            The blueprint's name, for the message.

        Returns
        -------
        str | None
            The refusal, with the two ways out, or None.
        """
        if self.status is PinStatus.NOT_INSTALLED:
            return (
                f"Blueprint {blueprint_name!r} is pinned to roms-tools {self.pinned}, "
                f"but roms-tools is not installed. Install it: "
                f"{_install_hint(str(self.pinned))}"
            )
        if self.status is not PinStatus.MISMATCH:
            return None
        return (
            f"Blueprint {blueprint_name!r} is pinned to roms-tools {self.pinned}, but "
            f"roms-tools {self.installed} is installed. Forge inputs generated with a "
            "different roms-tools version can differ.\n"
            "Either install the pinned version:\n"
            f"    {_install_hint(str(self.pinned))}\n"
            "or accept the installed version and record it in the blueprint:\n"
            f"    {PIN_COMMAND} <blueprint file>\n"
            "In a workplan, pin the step's source blueprint, or set "
            "code.roms_tools.version in the step's blueprint_overrides, and run it "
            "again."
        )

    def warnings(self, blueprint_name: str) -> list[str]:
        """Return the messages to show for a run that may go ahead.

        Parameters
        ----------
        blueprint_name : str
            The blueprint's name, for the messages.

        Returns
        -------
        list[str]
            One message per warning; empty for an exact match of a release, and for
            an outcome that refuses the run (its :meth:`problem` says it all).
        """
        if self.refuses:
            return []
        messages: list[str] = []
        if self.status is PinStatus.UNPINNED:
            installed = (
                f" (roms-tools {self.installed} is installed)" if self.installed else ""
            )
            messages.append(
                f"Blueprint {blueprint_name!r} does not pin a roms-tools version"
                f"{installed}, so another environment can generate different Forge "
                f"inputs from it. To pin it: {PIN_COMMAND} <blueprint file>"
            )
        elif self.status is PinStatus.PATCH:
            messages.append(
                f"Blueprint {blueprint_name!r} is pinned to roms-tools {self.pinned}, "
                f"and roms-tools {self.installed}, a different patch release, is "
                "installed. Forge inputs can still differ between patch releases. To "
                f"record the installed version: {PIN_COMMAND} <blueprint file>"
            )
        if self.installed and is_development_build(self.installed):
            messages.append(
                f"roms-tools {self.installed} is a development build: the inputs it "
                "generates cannot be reproduced exactly from a version pin."
            )
        return messages


def check_roms_tools_pin(
    pinned: str | None, installed: str | None
) -> RomsToolsPinCheck:
    """Compare an installed roms-tools version with a blueprint's pin.

    A pin matches when it equals the installed version's public part (PEP 440
    equality, so ``5.5`` matches ``5.5.0``). When both are final releases of the same
    epoch and major.minor, a different patch release only warns, in either direction.
    Any other difference refuses, a pre-release or development build that is not an
    exact match included: setuptools_scm labels a build of roms-tools main after the
    5.5.0 tag ``5.5.1.devN``, and those builds are the likeliest to change outputs.

    Parameters
    ----------
    pinned : str | None
        The blueprint's ``code.roms_tools.version``, or None when it pins nothing.
    installed : str | None
        The installed roms-tools version, or None when it is not installed.

    Returns
    -------
    RomsToolsPinCheck
        The outcome, with both versions.
    """
    if pinned is None:
        status = PinStatus.UNPINNED
    elif installed is None:
        status = PinStatus.NOT_INSTALLED
    else:
        try:
            have, want = Version(installed), Version(pinned)
        except InvalidVersion:
            status = PinStatus.MISMATCH
        else:
            if Version(have.public) == want:
                status = PinStatus.MATCHED
            elif (
                _is_final(have)
                and _is_final(want)
                and _major_minor(have) == _major_minor(want)
            ):
                status = PinStatus.PATCH
            else:
                status = PinStatus.MISMATCH
    return RomsToolsPinCheck(status=status, pinned=pinned, installed=installed)


def installed_roms_tools() -> str | None:
    """Return the installed roms-tools version, or None when it is not installed."""
    return package_version(ROMS_TOOLS)


def roms_tools_pin_check(pinned: str | None) -> RomsToolsPinCheck:
    """Compare this environment's roms-tools with a blueprint's pin.

    Parameters
    ----------
    pinned : str | None
        The blueprint's ``code.roms_tools.version``, or None when it pins nothing.

    Returns
    -------
    RomsToolsPinCheck
        The outcome, with both versions.
    """
    return check_roms_tools_pin(pinned, installed_roms_tools())


def blueprint_pin_check(blueprint: ForgeBlueprint) -> RomsToolsPinCheck:
    """Compare this environment's roms-tools with ``blueprint``'s ``code.roms_tools``.

    Parameters
    ----------
    blueprint : ForgeBlueprint
        The blueprint whose pin is checked.

    Returns
    -------
    RomsToolsPinCheck
        The outcome, with both versions.
    """
    pin = blueprint.code.roms_tools
    return roms_tools_pin_check(pin.version if pin else None)
