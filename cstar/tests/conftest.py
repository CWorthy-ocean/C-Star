import os
from collections.abc import Generator
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

# pytest-xdist workers start with COLUMNS=80 and LINES=24 set. The CLI modules
# build their rich Console at import, and a Console built with COLUMNS set keeps
# that width, ignoring the COLUMNS a test passes to CliRunner. Drop both before
# any of those modules is imported, so a worker sizes output as a serial run does.
for _name in ("COLUMNS", "LINES"):
    os.environ.pop(_name, None)


@pytest.fixture(scope="session")
def package_path() -> Path:
    """Fixture that returns the path to the repository root directory.

    Returns
    -------
    Path
    """
    return Path(__file__).parent.parent.parent


@pytest.fixture(scope="session")
def tests_path(package_path: Path) -> Path:
    """Fixture that returns the path to the directory containing C-Star tests.

    Returns
    -------
    Path
    """
    return package_path / "cstar" / "tests"


@pytest.fixture(scope="session", autouse=True)
def skip_html_checks_for_performance() -> Generator[None, None, None]:
    """
    Global auto-use that skips the head checks used to see if HTTP input datasets are HTML.
    For our test cases, they are always files, except for when we explicitly test that they,
    aren't, and those tests apply patches on top of this one.

    This is purely to speed up tests.
    """
    fake_response = Mock()
    fake_response.headers = {"Content-Type": "application/octet-stream"}
    with patch("cstar.io.source_data.requests.head", return_value=fake_response):
        yield


@pytest.fixture(scope="session")
def mock_user_env_name() -> str:
    """Return a unique name for a temporary user .env config file.

    Returns
    -------
    str
        The name of the .env file
    """
    return ".mock.env"
