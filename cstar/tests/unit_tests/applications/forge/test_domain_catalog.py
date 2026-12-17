"""Tests for DomainCatalog GitHub URL handling."""

import functools
import http.server
import logging
import os
import shutil
import subprocess
import sys
import threading
import urllib.request
import warnings
from collections.abc import Iterator
from pathlib import Path
from unittest import mock
from unittest.mock import patch

import fsspec
import pytest
import yaml

from cstar.applications.forge.models import ModelSpec
from cstar.base.deprecation import CstarDeprecationWarning
from cstar.base.exceptions import CatalogLocationError
from cstar.catalog.domain_catalog import (
    _DEFAULT_CATALOG_ROOT,
    DomainCatalog,
    LayeredCatalog,
    _is_github_catalog_url,
    _parse_github_catalog_url,
    default_catalog_stack,
    spec_entry_name,
    user_catalog_root,
)
from cstar.wizard.fields import _dd_options, _dd_values


@pytest.mark.parametrize(
    "url,expected",
    [
        (
            "https://github.com/CWorthy-ocean/cstar-forge",
            ("CWorthy-ocean", "cstar-forge", "main", Path(".")),
        ),
        (
            "https://github.com/CWorthy-ocean/cstar-forge/",
            ("CWorthy-ocean", "cstar-forge", "main", Path(".")),
        ),
        (
            "https://github.com/CWorthy-ocean/cstar-forge/tree/main/cstar_forge/catalog",
            ("CWorthy-ocean", "cstar-forge", "main", Path("cstar_forge/catalog")),
        ),
        (
            "https://github.com/CWorthy-ocean/cstar-forge/tree/develop/cstar_forge/catalog",
            ("CWorthy-ocean", "cstar-forge", "develop", Path("cstar_forge/catalog")),
        ),
        (
            "git@github.com:CWorthy-ocean/cstar-forge.git",
            ("CWorthy-ocean", "cstar-forge", "main", Path(".")),
        ),
        (
            "HTTPS://GitHub.com/CWorthy-ocean/cstar-forge/tree/main/Catalog",
            ("CWorthy-ocean", "cstar-forge", "main", Path("Catalog")),
        ),
    ],
)
def test_parse_github_catalog_url(url, expected):
    assert _parse_github_catalog_url(url) == expected


def test_is_github_catalog_url():
    assert _is_github_catalog_url("https://github.com/org/repo")
    assert _is_github_catalog_url("git@github.com:org/repo.git")
    assert not _is_github_catalog_url("/local/path/with/github/in/name")
    assert not _is_github_catalog_url("local")


def test_github_catalog_uses_org_and_repo():
    url = "https://github.com/CWorthy-ocean/cstar-forge"
    with patch("cstar.catalog.domain_catalog.fsspec.filesystem") as mock_fs:
        instance = mock_fs.return_value
        instance.protocol = "github"
        instance.exists = lambda _path: False
        instance.ls = lambda _path, detail=False: []
        instance.glob = lambda _pattern: []
        catalog = DomainCatalog(
            catalog_root=url,
            suppress_validation=True,
        )
    mock_fs.assert_called_once_with(
        "github", org="CWorthy-ocean", repo="cstar-forge", sha="main"
    )
    assert catalog.catalog_root == Path(".")
    assert catalog._fs is instance


def test_parse_github_catalog_url_invalid():
    with pytest.raises(ValueError, match="Could not parse GitHub org/repo"):
        _parse_github_catalog_url("https://github.com/only-org")


# ---------------------------------------------------------------------------
# register_output / register_forcing / register_domain_from_dict /
# register_model_from_settings -- the "save modified specs to catalog" writers
# ---------------------------------------------------------------------------
@pytest.fixture
def isolated_catalog(tmp_path):
    import shutil

    from cstar.catalog.domain_catalog import _DEFAULT_CATALOG_ROOT

    root = tmp_path / "catalog"
    # Copy the BUNDLED catalog (not default_catalog.catalog_root, which is now
    # the writable *user* layer -- empty/nonexistent in tests, see conftest.py).
    shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
    return DomainCatalog(catalog_root=root)


def test_register_output_writes_and_rescans(isolated_catalog):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    out = _cat.output_data("daily-restarts")
    isolated_catalog.register_output("my-output", out, description="test out")
    assert "my-output" in isolated_catalog.output_names
    assert isolated_catalog.output_data("my-output") == out  # description popped


def test_register_output_refuses_collision(isolated_catalog):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    out = _cat.output_data("daily-restarts")
    with pytest.raises(FileExistsError):
        isolated_catalog.register_output("daily-restarts", out)


def test_retired_output_name_errors_naming_the_replacement(isolated_catalog):
    for catalog in (isolated_catalog, LayeredCatalog([isolated_catalog])):
        assert "standard" not in catalog.output_names
        with pytest.raises(KeyError, match="has been removed.*'daily-restarts'"):
            catalog.output_data("standard")
    with pytest.raises(KeyError, match="not found") as plain:
        isolated_catalog.output_data("no-such-output")
    assert "removed" not in str(plain.value)


def test_user_layer_defining_standard_output_still_loads_it(isolated_catalog, tmp_path):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    out = _cat.output_data("daily-restarts")
    user_root = tmp_path / "user-catalog"
    user_root.mkdir()
    user = DomainCatalog(catalog_root=user_root, suppress_validation=True)
    user.register_output("standard", out)
    layered = LayeredCatalog([user, isolated_catalog])
    assert "standard" in layered.output_names
    assert layered.output_data("standard") == out


def test_register_forcing_writes_and_rescans(isolated_catalog):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    fdata = _cat.forcing_data("glorys-era5-unified")
    fi = {
        "initial_conditions": fdata["initial_conditions"],
        "forcing": fdata["forcing"],
    }
    isolated_catalog.register_forcing("my-forcing", fi, description="test forcing")
    assert "my-forcing" in isolated_catalog.forcing_names
    reloaded = isolated_catalog.forcing_data("my-forcing")
    assert reloaded["initial_conditions"] == fi["initial_conditions"]


def test_register_forcing_no_longer_accepts_cdr_forcing(isolated_catalog):
    """CDR configuration moved out of ForcingSpec into its own CdrSpec entry
    type -- register_forcing must no longer accept a cdr_forcing kwarg.
    """
    from cstar.catalog.domain_catalog import default_catalog as _cat

    fdata = _cat.forcing_data("glorys-era5-unified")
    fi = {
        "initial_conditions": fdata["initial_conditions"],
        "forcing": fdata["forcing"],
    }
    with pytest.raises(TypeError):
        isolated_catalog.register_forcing(
            "no-cdr-forcing", fi, cdr_forcing={"foo": "bar"}
        )


# ---------------------------------------------------------------------------
# register_cdr / cdr_names / cdr_data -- the new CdrSpec catalog entry type
# ---------------------------------------------------------------------------


def test_register_cdr_yaml_mode_round_trip(isolated_catalog):
    isolated_catalog.register_cdr(
        "my-cdr-yaml",
        description="test cdr",
        mode="yaml",
        cdr_forcing={"foo": "bar"},
    )
    assert "my-cdr-yaml" in isolated_catalog.cdr_names
    reloaded = isolated_catalog.cdr_data("my-cdr-yaml")
    assert reloaded["mode"] == "yaml"
    assert reloaded["cdr_forcing"] == {"foo": "bar"}
    assert reloaded["cdr_forcing_file"] is None
    assert reloaded["description"] == "test cdr"


def test_register_cdr_netcdf_mode_round_trip(isolated_catalog):
    file_ref = {"location": "/some/path/cdr.nc", "content_hash": "abc123"}
    isolated_catalog.register_cdr(
        "my-cdr-netcdf",
        mode="netcdf",
        cdr_forcing_file=file_ref,
    )
    assert "my-cdr-netcdf" in isolated_catalog.cdr_names
    reloaded = isolated_catalog.cdr_data("my-cdr-netcdf")
    assert reloaded["mode"] == "netcdf"
    assert reloaded["cdr_forcing_file"] == file_ref
    assert reloaded["cdr_forcing"] is None


def test_register_cdr_none_and_upscaled_modes(isolated_catalog):
    isolated_catalog.register_cdr("my-cdr-none", mode="none")
    isolated_catalog.register_cdr("my-cdr-upscaled", mode="upscaled")
    assert isolated_catalog.cdr_data("my-cdr-none")["cdr_forcing"] is None
    assert isolated_catalog.cdr_data("my-cdr-upscaled")["cdr_forcing_file"] is None


def test_register_cdr_invalid_mode_raises(isolated_catalog):
    with pytest.raises(ValueError, match="mode must be one of"):
        isolated_catalog.register_cdr("bad-mode", mode="bogus")


@pytest.mark.parametrize(
    "mode,kwargs",
    [
        ("none", {"cdr_forcing": {"foo": "bar"}}),
        ("none", {"cdr_forcing_file": {"location": "x", "content_hash": "y"}}),
        ("upscaled", {"cdr_forcing": {"foo": "bar"}}),
        ("simple", {}),
        ("yaml", {"cdr_forcing_file": {"location": "x", "content_hash": "y"}}),
        ("netcdf", {}),
        (
            "netcdf",
            {
                "cdr_forcing": {"foo": "bar"},
                "cdr_forcing_file": {"location": "x", "content_hash": "y"},
            },
        ),
    ],
)
def test_register_cdr_incoherent_mode_field_combo_raises(
    isolated_catalog, mode, kwargs
):
    with pytest.raises(ValueError):
        isolated_catalog.register_cdr(f"incoherent-{mode}", mode=mode, **kwargs)


def test_register_cdr_refuses_collision(isolated_catalog):
    isolated_catalog.register_cdr("dup-cdr", mode="none")
    with pytest.raises(FileExistsError):
        isolated_catalog.register_cdr("dup-cdr", mode="none")


def test_register_domain_from_dict_round_trips(isolated_catalog):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    ddata = _cat.domain_data("wio-toy")
    isolated_catalog.register_domain_from_dict("my-domain", ddata)
    assert "my-domain" in isolated_catalog.domain_names
    assert isolated_catalog.domain_data("my-domain") == ddata
    domain_spec = isolated_catalog.specs_dir / "DomainSpec"
    assert isolated_catalog.domain_path("my-domain") == domain_spec / "my-domain.yaml"
    assert not (domain_spec / "my-domain").exists()


def test_register_model_from_settings_clones_code_block(isolated_catalog):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    base_path = _cat.model_path("cson_roms-marbl_v0.1")
    isolated_catalog.register_model_from_settings(
        "my-model",
        {"param": {"nt_passive": 0}},
        base_path,
        description="m",
    )
    assert "my-model" in isolated_catalog.model_names
    data = isolated_catalog.model_data("my-model")
    assert data["model_settings"] == {"param": {"nt_passive": 0}}
    base = _cat.model_data("cson_roms-marbl_v0.1")
    assert data["code"] == base["code"]
    assert data["bgc_mode"] == base["bgc_mode"]
    assert data["use_pio"] == base["use_pio"]


def test_register_model_from_settings_applies_live_overrides(isolated_catalog):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    base_path = _cat.model_path("cson_roms-marbl_v0.1")
    base_code = _cat.model_data("cson_roms-marbl_v0.1")["code"]
    isolated_catalog.register_model_from_settings(
        "my-model-pio",
        {"param": {"nt_passive": 0}},
        base_path,
        description="m",
        bgc_mode="none",
        use_pio=True,
        roms_ref="main",
    )
    data = isolated_catalog.model_data("my-model-pio")
    assert data["use_pio"] is True
    assert data["bgc_mode"] == "none"
    assert data["code"]["roms"]["commit"] == "main"
    assert "branch" not in data["code"]["roms"]
    # Unused repos (pio/marbl) survive verbatim so the toggles stay usable later.
    assert data["code"]["pio"] == base_code["pio"]
    assert data["code"]["marbl"] == base_code["marbl"]


def test_register_model_from_settings_stores_the_cdr_lite_bgc_mode(isolated_catalog):
    from cstar.applications.forge.models import ModelSpec
    from cstar.catalog.domain_catalog import default_catalog as _cat

    base_path = _cat.model_path("roms-marbl-0.9-default")
    isolated_catalog.register_model_from_settings(
        "my-cdr-lite-model",
        {"cppdefs": {"marbl": False}, "param": {"nt_passive": 0}},
        base_path,
        description="m",
        bgc_mode="cdr_lite",
    )
    data = isolated_catalog.model_data("my-cdr-lite-model")
    assert data["bgc_mode"] == "cdr_lite"
    # the saved spec loads as a ModelSpec (the typed ``bgc_mode`` accepts it)
    assert ModelSpec(**{**data, "name": "my-cdr-lite-model"}).bgc_mode == "cdr_lite"


def test_register_model_from_settings_applies_marbl_ref(isolated_catalog):
    from cstar.catalog.domain_catalog import default_catalog as _cat

    base_path = _cat.model_path("cson_roms-marbl_v0.1")
    base_code = _cat.model_data("cson_roms-marbl_v0.1")["code"]
    isolated_catalog.register_model_from_settings(
        "my-model-marbl",
        {"param": {"nt_passive": 0}},
        base_path,
        description="m",
        marbl_ref="my-marbl-tag",
    )
    data = isolated_catalog.model_data("my-model-marbl")
    assert data["code"]["marbl"]["commit"] == "my-marbl-tag"
    assert "branch" not in data["code"]["marbl"]
    assert data["code"]["marbl"]["location"] == base_code["marbl"]["location"]
    # roms untouched when only marbl_ref is overridden
    assert data["code"]["roms"] == base_code["roms"]


# ---------------------------------------------------------------------------
# LayeredCatalog (user layer over the read-only bundled layer) + user_catalog_root
# ---------------------------------------------------------------------------


def _write_domain(root: Path, name: str, **extra) -> None:
    """Write a minimal ``specs/DomainSpec/<name>.yaml`` by hand, bypassing
    register_domain_from_dict so it can be written into a read-only-intended
    store before the store object exists.
    """
    path = root / "specs" / "DomainSpec" / f"{name}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    data = {"grid_name": name, **extra}
    with path.open("w") as f:
        yaml.safe_dump(data, f)


class TestLayeredCatalog:
    """New coverage for the layered-catalog refactor (LayeredCatalog, DomainCatalog
    read_only/label, user_catalog_root, and the wizard's badge-aware dropdown
    options -- see cstar/catalog/domain_catalog.py and cstar/wizard/wizard.py).
    """

    # -- union reads, precedence, collisions ------------------------------

    def test_union_read_top_first_precedence_and_collision_logged(
        self, tmp_path, caplog
    ):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        bottom_root.mkdir()
        # Hand-built collision: both layers define "shared-domain", with
        # different content, so top-first precedence is actually observable.
        _write_domain(top_root, "shared-domain", description="from top")
        _write_domain(bottom_root, "shared-domain", description="from bottom")
        _write_domain(bottom_root, "bottom-only-domain")

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root,
            suppress_validation=True,
            read_only=True,
            label="bottom",
        )

        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            layered = LayeredCatalog([top, bottom])

        assert "domain:shared-domain" in caplog.text
        assert layered.domain_names == ["bottom-only-domain", "shared-domain"]
        # top-first precedence: reading the colliding name returns top's data.
        assert layered.domain_data("shared-domain")["description"] == "from top"
        assert layered.collisions() == {"domain:shared-domain": ["top", "bottom"]}

    def test_entry_source_and_unknown_key_error(self, tmp_path):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        bottom_root.mkdir()
        _write_domain(bottom_root, "bottom-domain")

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root,
            suppress_validation=True,
            read_only=True,
            label="bottom",
        )
        layered = LayeredCatalog([top, bottom])

        assert layered.entry_source("domain", "bottom-domain") == "bottom"
        with pytest.raises(KeyError):
            layered.entry_source("domain", "no-such-domain")

    # -- writers -----------------------------------------------------------

    def test_register_writes_into_top_store(self, tmp_path):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        shutil.copytree(_DEFAULT_CATALOG_ROOT, bottom_root)

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root, read_only=True, label="bundled"
        )
        layered = LayeredCatalog([top, bottom])

        layered.register_domain_from_dict("brand-new-domain", {"grid_name": "x"})
        assert "brand-new-domain" in top.domain_names
        assert "brand-new-domain" not in bottom.domain_names
        # Written into the TOP store's on-disk tree, not just its in-memory registry.
        assert (top_root / "specs" / "DomainSpec" / "brand-new-domain.yaml").exists()
        assert not (
            bottom_root / "specs" / "DomainSpec" / "brand-new-domain.yaml"
        ).exists()

    def test_register_collision_with_bottom_layer_raises_and_names_store(
        self, tmp_path
    ):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        shutil.copytree(_DEFAULT_CATALOG_ROOT, bottom_root)

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root, read_only=True, label="bundled"
        )
        layered = LayeredCatalog([top, bottom])

        existing_domain = bottom.domain_names[0]
        with pytest.raises(FileExistsError, match="bundled"):
            layered.register_domain_from_dict(existing_domain, {"grid_name": "x"})

    def test_register_cdr_writes_into_top_store(self, tmp_path):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        shutil.copytree(_DEFAULT_CATALOG_ROOT, bottom_root)

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root, read_only=True, label="bundled"
        )
        layered = LayeredCatalog([top, bottom])

        layered.register_cdr("brand-new-cdr", mode="none")
        assert "brand-new-cdr" in layered.cdr_names
        assert "brand-new-cdr" in top.cdr_names
        assert "brand-new-cdr" not in bottom.cdr_names
        assert (top_root / "specs" / "CdrSpec" / "brand-new-cdr.yaml").exists()
        assert layered.cdr_data("brand-new-cdr")["mode"] == "none"

    def test_register_cdr_collision_with_bottom_layer_raises_and_names_store(
        self, tmp_path
    ):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        shutil.copytree(_DEFAULT_CATALOG_ROOT, bottom_root)
        (bottom_root / "specs" / "CdrSpec").mkdir(parents=True)
        with (bottom_root / "specs" / "CdrSpec" / "shared-cdr.yaml").open("w") as f:
            yaml.safe_dump({"mode": "none"}, f)

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root, read_only=True, label="bundled"
        )
        layered = LayeredCatalog([top, bottom])

        with pytest.raises(FileExistsError, match="bundled"):
            layered.register_cdr("shared-cdr", mode="none")

    def test_cdr_union_read_top_first_precedence(self, tmp_path):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        shutil.copytree(_DEFAULT_CATALOG_ROOT, bottom_root)
        # Hand-write a bottom-layer-only CdrSpec entry (mirrors _write_domain's
        # bypass-the-writer approach for a store not yet writable).
        (bottom_root / "specs" / "CdrSpec").mkdir(parents=True)
        with (bottom_root / "specs" / "CdrSpec" / "from-bundled.yaml").open("w") as f:
            yaml.safe_dump(
                {
                    "description": "",
                    "mode": "none",
                    "cdr_forcing": None,
                    "cdr_forcing_file": None,
                },
                f,
            )

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root, read_only=True, label="bundled"
        )
        layered = LayeredCatalog([top, bottom])
        layered.register_cdr("top-only-cdr", mode="upscaled")

        assert layered.cdr_names == ["from-bundled", "top-only-cdr"]
        # Union read resolves a bottom-layer-only entry through to its store.
        assert layered.cdr_data("from-bundled")["mode"] == "none"
        assert layered.entry_source("cdr", "from-bundled") == "bundled"
        assert layered.entry_source("cdr", "top-only-cdr") == "top"

    # -- read-only / non-local stores ---------------------------------------

    def test_read_only_store_mutators_raise_permission_error(self, tmp_path):
        root = tmp_path / "cat"
        shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
        cat = DomainCatalog(catalog_root=root, read_only=True)
        with pytest.raises(PermissionError):
            cat.register_output("my-output", {})
        with pytest.raises(PermissionError):
            cat.register_cdr("my-cdr", mode="none")

    def test_non_local_store_is_always_read_only(self):
        # Constructing a GitHub-backed store never hits the network here: fsspec's
        # filesystem() factory is mocked (mirroring test_github_catalog_uses_org_and_repo
        # above), so this only exercises the read_only-forcing logic, not fsspec/HTTP.
        url = "https://github.com/CWorthy-ocean/cstar-forge"
        with patch("cstar.catalog.domain_catalog.fsspec.filesystem") as mock_fs:
            instance = mock_fs.return_value
            instance.protocol = "github"
            instance.exists = lambda _path: False
            instance.ls = lambda _path, detail=False: []
            instance.glob = lambda _pattern: []
            cat = DomainCatalog(
                catalog_root=url, suppress_validation=True, read_only=False
            )
        assert cat.read_only is True

    def test_layered_catalog_rejects_read_only_top(self, tmp_path):
        root = tmp_path / "cat"
        shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
        read_only_top = DomainCatalog(catalog_root=root, read_only=True)
        with pytest.raises(ValueError, match="writable local catalog"):
            LayeredCatalog([read_only_top])

    # -- user_catalog_root ---------------------------------------------------

    def test_user_catalog_root_env_override_first_of_multi_entry(
        self, monkeypatch, tmp_path
    ):
        first = tmp_path / "first"
        second = tmp_path / "second"
        monkeypatch.setenv("CSTAR_CATALOG", os.pathsep.join([str(first), str(second)]))
        assert user_catalog_root() == first.expanduser().resolve()

    def test_user_catalog_root_default_is_home_anchored(self, monkeypatch, tmp_path):
        # conftest.py forces CSTAR_CATALOG globally for test isolation --
        # monkeypatch it away for this test only, never unset it globally.
        monkeypatch.delenv("CSTAR_CATALOG", raising=False)
        monkeypatch.setattr(Path, "home", lambda: tmp_path)
        assert user_catalog_root() == tmp_path / "cstar" / "catalog"

    # -- laziness -------------------------------------------------------------

    def test_default_catalog_is_lazy_and_creates_nothing(self, tmp_path):
        nonexistent = tmp_path / "does-not-exist" / "catalog"
        env = dict(os.environ)
        env["CSTAR_CATALOG"] = str(nonexistent)
        code = (
            "import cstar.catalog.domain_catalog as dc\n"
            "assert dc._default_catalog is None\n"
            "import pathlib\n"
            f"assert not pathlib.Path({str(nonexistent)!r}).exists()\n"
            "print('OK')\n"
        )
        result = subprocess.run(
            [sys.executable, "-c", code],
            env=env,
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, result.stderr
        assert "OK" in result.stdout
        assert not nonexistent.exists()

    # -- forge_blueprint scanning on the bundled store -----------------------

    def test_forge_blueprint_names_finds_shipped_flat_blueprints(self):
        bundled = DomainCatalog(catalog_root=_DEFAULT_CATALOG_ROOT)
        expected = {
            "wio-toy-example",
            "wio-toy-simple",
        }
        assert set(bundled.blueprint_names("forge")) >= expected
        assert set(bundled.forge_blueprint_names) >= expected
        path = bundled.forge_blueprint_path("wio-toy-simple")
        assert path.name == "wio-toy-simple.yaml"
        assert path.parent.name == "forge"
        assert path.exists()
        assert bundled.legacy_blueprints == []

    # -- wizard integration ---------------------------------------------------

    def test_wizard_default_blueprint_path_under_user_layer(self):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import ForgeBlueprintWizard

        wiz = ForgeBlueprintWizard()
        result = wiz.review_card._default_blueprint_path("some-name")
        expected_dir = Path(os.environ["CSTAR_CATALOG"]).expanduser().resolve()
        assert Path(result) == expected_dir / "blueprints" / "forge" / "some-name.yaml"

    def test_wizard_dd_options_mixed_badges_are_all_tuples(self, tmp_path):
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import ForgeBlueprintWizard

        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_root.mkdir()
        shutil.copytree(_DEFAULT_CATALOG_ROOT, bottom_root)
        _write_domain(top_root, "top-only-domain")

        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="user"
        )
        bottom = DomainCatalog(
            catalog_root=bottom_root, read_only=True, label="bundled"
        )
        layered = LayeredCatalog([top, bottom])

        wiz = ForgeBlueprintWizard(catalog=layered)
        options = _dd_options(wiz.catalog, layered.domain_names, "domain")
        # Some entries need a badge (bottom-sourced), so ipywidgets homogeneity
        # requires every entry -- including the un-badged top-only one -- to be
        # emitted as an explicit (label, value) tuple.
        assert all(isinstance(o, tuple) for o in options)
        label_by_value = {value: label for label, value in options}
        assert label_by_value["top-only-domain"] == "top-only-domain"  # no badge
        assert label_by_value["gulf-guinea-toy"] == "gulf-guinea-toy (bundled)"
        # dd_values recovers the bare names regardless of the tuple-badging.
        assert set(_dd_values(wiz.domain_card.domain_dd)) >= {
            "top-only-domain",
            "gulf-guinea-toy",
        }

        # The real widget is built with prefix=["<custom>"] (see
        # ForgeBlueprintWizard.__init__): the mixed badge case is exactly the
        # scenario _dd_options's docstring warns about -- a str/tuple mix
        # would make ipywidgets silently store dd.value as a raw tuple -- so
        # confirm the sentinel is folded into the same homogeneous tuple list
        # and that setting dd.value to it still assigns the bare sentinel.
        assert all(isinstance(o, tuple) for o in wiz.domain_card.domain_dd.options)
        assert ("<custom>", "<custom>") in wiz.domain_card.domain_dd.options
        wiz.domain_card.domain_dd.value = "<custom>"
        assert wiz.domain_card.domain_dd.value == "<custom>"

    def test_wizard_dd_options_no_badges_are_plain_strings(self, tmp_path):
        """A single (non-layered) DomainCatalog has no ``entry_source`` -- every
        name's "badge" lookup is skipped, so ``_dd_options`` must fall back to
        plain strings (not homogeneous tuples), matching pre-layering behavior
        and staying compatible with a plain sentinel prefix.
        """
        pytest.importorskip("ipywidgets")
        from cstar.wizard.wizard import ForgeBlueprintWizard

        root = tmp_path / "cat"
        shutil.copytree(_DEFAULT_CATALOG_ROOT, root)
        cat = DomainCatalog(catalog_root=root)
        assert not hasattr(cat, "entry_source")

        wiz = ForgeBlueprintWizard(catalog=cat)
        options = _dd_options(wiz.catalog, cat.domain_names, "domain")
        assert all(isinstance(o, str) for o in options)
        assert all(isinstance(o, str) for o in wiz.domain_card.domain_dd.options)


class TestReviewFixes:
    """Regression tests for the adversarial-review findings on the layered refactor."""

    def test_bundled_root_is_always_read_only(self):
        cat = DomainCatalog()  # packaged catalog, no read_only flag
        assert cat.read_only is True
        with pytest.raises(PermissionError):
            cat.register_output("review-fix-probe", {"x": 1})

    def test_user_catalog_root_ignores_empty_env_segments(self, monkeypatch, tmp_path):
        from cstar.catalog.domain_catalog import user_catalog_root

        monkeypatch.setenv("CSTAR_CATALOG", os.pathsep + str(tmp_path / "cat"))
        assert user_catalog_root() == (tmp_path / "cat").resolve()

    def test_user_catalog_root_rejects_local_top(self, monkeypatch):
        from cstar.catalog.domain_catalog import user_catalog_root

        monkeypatch.setenv("CSTAR_CATALOG", "local")
        with pytest.raises(ValueError, match="read-only"):
            user_catalog_root()

    def test_build_catalog_stack_rejects_local_top_and_appends_bundled(
        self, monkeypatch, tmp_path
    ):
        from cstar.catalog.domain_catalog import build_catalog_stack

        with pytest.raises(ValueError, match="read-only"):
            build_catalog_stack(["local"])

        stack = build_catalog_stack([str(tmp_path / "mine")])
        assert [s.label for s in stack.stores] == ["user", "bundled"]
        # Bundled entries visible through a hand-built stack, same as the env path.
        assert "wio-toy" in stack.domain_names

    def test_layered_copy_domain_into_standalone_and_uniqueness(
        self, monkeypatch, tmp_path
    ):
        from cstar.catalog.domain_catalog import build_catalog_stack

        stack = build_catalog_stack([str(tmp_path / "mine")])
        target = DomainCatalog(
            catalog_root=tmp_path / "other", suppress_validation=True
        )
        stack.copy_domain("wio-toy", target)
        assert "wio-toy" in target.domain_names
        # Copying into the stack itself under the same name would shadow the
        # bundled entry -- writers reject that stack-wide.
        with pytest.raises(FileExistsError, match="bundled"):
            stack.copy_domain("wio-toy", stack)


# ---------------------------------------------------------------------------
# blueprints/<application>/<name>.yaml scan, legacy layouts, layered reads
# ---------------------------------------------------------------------------
def _write_bp(path: Path, application: str = "ucla_roms") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"name: {path.stem}\napplication: {application}\n")
    return path


def _catalog(root: Path, **kwargs) -> DomainCatalog:
    root.mkdir(parents=True, exist_ok=True)
    return DomainCatalog(catalog_root=root, suppress_validation=True, **kwargs)


class TestBlueprintLayout:
    def test_application_directories_are_scanned(self, tmp_path, caplog):
        root = tmp_path / "cat"
        forge = _write_bp(root / "blueprints" / "forge" / "a.yaml", "forge")
        rm = _write_bp(root / "blueprints" / "ucla_roms" / "a.yaml")
        dotted = _write_bp(root / "blueprints" / "ucla_roms" / "v0.1.x.yml")

        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            catalog = _catalog(root)

        assert not caplog.records
        assert catalog.blueprint_applications == ["forge", "ucla_roms"]
        assert catalog.blueprint_names("forge") == ["a"]
        assert catalog.blueprint_names("ucla_roms") == ["a", "v0.1.x"]
        assert catalog.blueprint_names("no-such-app") == []
        assert catalog.blueprint_path("forge", "a").samefile(forge)
        assert catalog.blueprint_path("ucla_roms", "a").samefile(rm)
        assert catalog.blueprint_path("ucla_roms", "v0.1.x").samefile(dotted)
        assert catalog.legacy_blueprints == []
        assert catalog.blueprints_dir == root.resolve() / "blueprints"
        assert catalog.blueprint_dir("forge") == catalog.blueprints_dir / "forge"
        assert not (catalog.blueprints_dir / "other").exists()

    def test_wrappers_delegate(self, tmp_path):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / "forge" / "f.yaml", "forge")
        rm = _write_bp(root / "blueprints" / "ucla_roms" / "r.yaml")
        catalog = _catalog(root)

        assert catalog.forge_blueprint_names == ["f"]
        assert catalog.ucla_roms_blueprint_names == ["r"]
        assert catalog.forge_blueprint_path("f") == catalog.blueprint_path("forge", "f")
        assert catalog.ucla_roms_blueprint_path("r").samefile(rm)
        # an int index returns the file, not a directory
        assert catalog.ucla_roms_blueprint(0).samefile(rm)
        assert catalog.ucla_roms_blueprint("r").samefile(rm)

    def test_blueprint_path_keyerror_lists_available(self, tmp_path):
        root = tmp_path / "cat"
        for n in ("a", "b", "c"):
            _write_bp(root / "blueprints" / "forge" / f"{n}.yaml", "forge")
        catalog = _catalog(root)

        with pytest.raises(KeyError) as exc:
            catalog.blueprint_path("forge", "zzz")
        msg = str(exc.value)
        assert "Blueprint 'zzz' for application 'forge' not found in catalog at" in msg
        assert "Available: a, b, c" in msg

    def test_removed_layouts_are_refused_and_name_the_migration(self, tmp_path):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / "old.forge_blueprint.yaml", "forge")
        _write_bp(root / "blueprints" / "B_flat.yaml")
        _write_bp(root / "blueprints" / "some-machine" / "nested" / "B_nested.yaml")
        _write_bp(root / "blueprints" / "roms_marbl" / "earlier.yaml")
        _write_bp(root / "blueprints" / "forge" / "new.yaml", "forge")

        with pytest.raises(CatalogLocationError) as exc:
            _catalog(root)

        text = str(exc.value)
        # The command first; the files, relative to the catalog, last.
        assert text.startswith(
            "The old catalog file layout was removed in cstar-ocean 0.20.0; use "
            f"`cstar admin migrate-catalog {root.resolve()}` to update your catalog."
        )
        for entry in (
            "blueprints/old.forge_blueprint.yaml",
            "blueprints/B_flat.yaml",
            "blueprints/some-machine/nested/B_nested.yaml",
            "blueprints/roms_marbl/earlier.yaml",
        ):
            assert entry in text.split("Files in the old layout: ")[1]
        assert str(root.resolve() / "blueprints") not in text

    @pytest.mark.parametrize(
        "relative",
        [
            "blueprints/old.forge_blueprint.yaml",
            "blueprints/B_flat.yaml",
            "blueprints/some-machine/nested/B_nested.yaml",
            "blueprints/roms_marbl/earlier.yaml",
        ],
    )
    def test_each_removed_blueprint_layout_is_refused_by_name(self, tmp_path, relative):
        root = tmp_path / "cat"
        path = _write_bp(root / relative)

        with pytest.raises(CatalogLocationError) as exc:
            _catalog(root)

        assert str(path.resolve().relative_to(root.resolve())) in str(exc.value)
        assert "cstar admin migrate-catalog" in str(exc.value)

    def test_allow_legacy_layout_records_but_does_not_serve(self, tmp_path):
        root = tmp_path / "cat"
        flat_forge = _write_bp(
            root / "blueprints" / "old.forge_blueprint.yaml", "forge"
        )
        flat_rm = _write_bp(root / "blueprints" / "B_flat.yaml")
        nested = _write_bp(
            root / "blueprints" / "some-machine" / "nested" / "B_nested.yaml"
        )
        earlier = _write_bp(root / "blueprints" / "roms_marbl" / "earlier.yaml")
        new = _write_bp(root / "blueprints" / "forge" / "new.yaml", "forge")

        catalog = _catalog(root, allow_legacy_layout=True)

        legacy = {(a, n): p for a, n, p in catalog.legacy_blueprints}
        assert set(legacy) == {
            ("forge", "old"),
            ("ucla_roms", "flat"),
            ("ucla_roms", "nested"),
            ("ucla_roms", "earlier"),
        }
        assert legacy[("forge", "old")].samefile(flat_forge)
        assert legacy[("ucla_roms", "flat")].samefile(flat_rm)
        assert legacy[("ucla_roms", "nested")].samefile(nested)
        assert legacy[("ucla_roms", "earlier")].samefile(earlier)
        # only the current layout is served
        assert catalog.blueprint_applications == ["forge"]
        assert catalog.blueprint_names("forge") == ["new"]
        assert catalog.forge_blueprint_path("new").samefile(new)
        assert catalog.ucla_roms_blueprint_names == []
        with pytest.raises(KeyError):
            catalog.forge_blueprint_path("old")
        with pytest.raises(KeyError):
            catalog.ucla_roms_blueprint_path("nested")
        assert not any(
            f.samefile(nested) for f in catalog._find_ucla_roms_blueprint_files()
        )
        # a returned list is a copy
        catalog.legacy_blueprints.clear()
        assert len(catalog.legacy_blueprints) == 4

    def test_a_current_layout_catalog_is_not_refused(self, tmp_path):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / "forge" / "new.yaml", "forge")
        _write_bp(root / "blueprints" / "ucla_roms" / "x.yaml")

        assert _catalog(root).legacy_blueprints == []

    def test_a_removed_blueprint_with_a_current_name_is_marked_for_hand_removal(
        self, tmp_path
    ):
        root = tmp_path / "cat"
        new = _write_bp(root / "blueprints" / "forge" / "same.yaml", "forge")
        old = _write_bp(root / "blueprints" / "same.forge_blueprint.yaml", "forge")

        with pytest.raises(CatalogLocationError) as exc:
            _catalog(root)
        assert (
            "blueprints/same.forge_blueprint.yaml (same name as a blueprint in "
            "blueprints/: move or delete it by hand)"
        ) in str(exc.value)

        catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.blueprint_path("forge", "same").samefile(new)
        [(application, name, path)] = catalog.legacy_blueprints
        assert (application, name) == ("forge", "same")
        assert path.samefile(old)

    def test_flat_legacy_file_wins_and_loser_is_still_recorded(self, tmp_path):
        root = tmp_path / "cat"
        nested = _write_bp(root / "blueprints" / "m" / "dup" / "B_dup.yaml")
        flat = _write_bp(root / "blueprints" / "B_dup.yaml")
        other = _write_bp(root / "blueprints" / "m" / "zed" / "B_zed.yaml")

        catalog = _catalog(root, allow_legacy_layout=True)

        legacy = catalog.legacy_blueprints
        # winners first (flat dup, per-machine zed), then the loser
        assert [(a, n) for a, n, _ in legacy] == [
            ("ucla_roms", "dup"),
            ("ucla_roms", "zed"),
            ("ucla_roms", "dup"),
        ]
        assert legacy[0][2].samefile(flat)
        assert legacy[1][2].samefile(other)
        assert legacy[2][2].samefile(nested)
        assert catalog.ucla_roms_blueprint_names == []
        with pytest.raises(CatalogLocationError) as exc:
            _catalog(root)
        assert "blueprints/m/dup/B_dup.yaml" in str(exc.value)

    def test_earlier_application_name_directory_is_a_removed_layout(self, tmp_path):
        root = tmp_path / "cat"
        old = _write_bp(root / "blueprints" / "roms_marbl" / "x.yaml")

        with pytest.raises(CatalogLocationError, match="blueprints/roms_marbl/x.yaml"):
            _catalog(root)

        catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.blueprint_applications == []
        assert catalog.blueprint_names("roms_marbl") == []
        assert catalog.ucla_roms_blueprint_names == []
        [(application, name, path)] = catalog.legacy_blueprints
        assert (application, name) == ("ucla_roms", "x")
        assert path.samefile(old)
        # new files belong in the current layout, whichever name asks
        assert (
            catalog.blueprint_dir("roms_marbl") == catalog.blueprints_dir / "ucla_roms"
        )

    def test_an_earlier_name_directory_beside_its_current_entry_is_refused(
        self, tmp_path
    ):
        root = tmp_path / "cat"
        new = _write_bp(root / "blueprints" / "ucla_roms" / "x.yaml")
        old = _write_bp(root / "blueprints" / "roms_marbl" / "x.yaml")

        with pytest.raises(CatalogLocationError, match="move or delete it by hand"):
            _catalog(root)

        catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.blueprint_names("ucla_roms") == ["x"]
        assert catalog.blueprint_path("ucla_roms", "x").samefile(new)
        assert catalog.blueprint_path("roms_marbl", "x").samefile(new)
        [(_, _, path)] = catalog.legacy_blueprints
        assert path.samefile(old)

    def test_earlier_application_name_directory_loses_to_a_flat_legacy_file(
        self, tmp_path
    ):
        # Flat files are classified before application directories, so among
        # removed forms the flat file wins and the earlier-name entry is the
        # duplicate that is reported and left alone.
        root = tmp_path / "cat"
        flat = _write_bp(root / "blueprints" / "B_x.yaml")
        old = _write_bp(root / "blueprints" / "roms_marbl" / "x.yaml")

        catalog = _catalog(root, allow_legacy_layout=True)

        legacy = catalog.legacy_blueprints
        assert [(a, n) for a, n, _ in legacy] == [("ucla_roms", "x")] * 2
        assert legacy[0][2].samefile(flat)
        assert legacy[1][2].samefile(old)
        assert catalog.ucla_roms_blueprint_names == []

    def test_bundled_catalog_has_no_removed_layout(self, caplog):
        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            bundled = DomainCatalog(read_only=True)

        assert bundled.legacy_blueprints == []
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    def test_hidden_directories_and_files_are_skipped(self, tmp_path, caplog):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / ".ipynb_checkpoints" / "x-checkpoint.yaml")
        _write_bp(root / "blueprints" / "forge" / ".hidden.yaml", "forge")
        _write_bp(root / "blueprints" / "forge" / "real.yaml", "forge")
        _write_bp(root / "blueprints" / ".B_hidden.yaml")
        _write_bp(root / "blueprints" / "m" / ".ipynb_checkpoints" / "B_c.yaml")
        _write_bp(root / "blueprints" / "m" / "n" / ".B_h.yaml")

        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            catalog = _catalog(root)

        assert catalog.blueprint_applications == ["forge"]
        assert catalog.blueprint_names("forge") == ["real"]
        assert catalog.legacy_blueprints == []
        assert not caplog.records

    def test_directory_classification(self, tmp_path, caplog):
        root = tmp_path / "cat"
        bp = root / "blueprints"
        (bp / "empty").mkdir(parents=True)
        # a stray sidecar beside <name>/ dirs does not make an application
        _write_bp(bp / "machine" / "_grid.yaml")
        nested = _write_bp(bp / "machine" / "n1" / "B_n1.yaml")

        with caplog.at_level(logging.DEBUG, logger="cstar.catalog.domain_catalog"):
            catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.blueprint_applications == []
        assert catalog.blueprint_names("machine") == []
        assert [p for _, _, p in catalog.legacy_blueprints] == [nested]
        assert "Ignoring files in legacy machine directory" in caplog.text
        assert "_grid.yaml" in caplog.text
        assert catalog.blueprint_names("empty") == []

    def test_every_file_in_a_legacy_name_directory_is_recorded(self, tmp_path):
        root = tmp_path / "cat"
        one = _write_bp(root / "blueprints" / "m" / "single" / "B_whatever.yaml")
        a = _write_bp(root / "blueprints" / "m" / "multi" / "B_a.yaml")
        b = _write_bp(root / "blueprints" / "m" / "multi" / "B_b.yml")
        _write_bp(root / "blueprints" / "m" / "multi" / "settings_B_a.yaml")

        catalog = _catalog(root, allow_legacy_layout=True)

        # one file: named after its directory; several: each by its stem minus B_
        legacy = {n: p for _, n, p in catalog.legacy_blueprints}
        assert sorted(legacy) == ["a", "b", "single"]
        assert legacy["single"].samefile(one)
        assert legacy["a"].samefile(a)
        assert legacy["b"].samefile(b)
        assert catalog.ucla_roms_blueprint_names == []

    def test_yaml_wins_over_yml_for_the_same_stem(self, tmp_path):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / "forge" / "x.yml", "forge")
        y = _write_bp(root / "blueprints" / "forge" / "x.yaml", "forge")

        catalog = _catalog(root)

        assert catalog.blueprint_names("forge") == ["x"]
        assert catalog.blueprint_path("forge", "x").samefile(y)

    def test_one_failing_directory_does_not_abort_its_siblings(
        self, tmp_path, monkeypatch, caplog
    ):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / "bad" / "x.yaml", "bad")
        _write_bp(root / "blueprints" / "forge" / "ok.yaml", "forge")
        _write_bp(root / "blueprints" / "m" / "n" / "B_n.yaml")
        _write_bp(root / "blueprints" / "m" / "boom" / "B_boom.yaml")
        _write_bp(root / "blueprints" / "B_flat.yaml")
        real = DomainCatalog._fs_list

        def flaky(self, path):
            if path.name in ("bad", "boom"):
                raise OSError("simulated listing failure")
            return real(self, path)

        monkeypatch.setattr(DomainCatalog, "_fs_list", flaky)
        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.blueprint_names("forge") == ["ok"]
        assert catalog.blueprint_names("bad") == []
        assert sorted(n for _, n, _ in catalog.legacy_blueprints) == ["flat", "n"]
        failures = [
            r.getMessage() for r in caplog.records if "Failed to scan" in r.getMessage()
        ]
        assert len(failures) == 2

    def test_each_directory_is_listed_once(self, tmp_path, monkeypatch):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / "forge" / "a.yaml", "forge")
        _write_bp(root / "blueprints" / "m" / "n" / "B_n.yaml")
        _write_bp(root / "blueprints" / "B_flat.yaml")
        calls: list[str] = []
        real = DomainCatalog._fs_list

        def counting(self, path):
            calls.append(str(path))
            return real(self, path)

        monkeypatch.setattr(DomainCatalog, "_fs_list", counting)
        _catalog(root, allow_legacy_layout=True)

        assert len(calls) == len(set(calls))
        assert len(calls) == 4  # blueprints/, forge/, m/, m/n/


class TestLayeredBlueprints:
    def _stack(self, tmp_path) -> LayeredCatalog:
        top_root, bottom_root = tmp_path / "top", tmp_path / "bottom"
        _write_bp(top_root / "blueprints" / "forge" / "shared.yaml", "forge")
        _write_bp(top_root / "blueprints" / "forge" / "top-only.yaml", "forge")
        _write_bp(bottom_root / "blueprints" / "forge" / "shared.yaml", "forge")
        _write_bp(bottom_root / "blueprints" / "ucla_roms" / "low.yaml")
        top = _catalog(top_root, label="top")
        bottom = _catalog(bottom_root, read_only=True, label="bottom")
        return LayeredCatalog([top, bottom])

    def test_union_across_stores(self, tmp_path, caplog):
        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            layered = self._stack(tmp_path)

        assert layered.blueprint_applications == ["forge", "ucla_roms"]
        assert layered.blueprint_names("forge") == ["shared", "top-only"]
        assert layered.forge_blueprint_names == ["shared", "top-only"]
        assert layered.ucla_roms_blueprint_names == ["low"]
        assert layered.blueprint_names("nope") == []
        assert layered.blueprints_dir == layered.top.blueprints_dir
        assert layered.blueprint_dir("forge") == layered.top.blueprint_dir("forge")
        # top-first precedence on the colliding name
        assert layered.blueprint_path("forge", "shared").samefile(
            layered.top.blueprint_path("forge", "shared")
        )
        assert layered.forge_blueprint_path("top-only").samefile(
            layered.top.blueprint_path("forge", "top-only")
        )
        assert layered.ucla_roms_blueprint(0).samefile(
            layered.stores[1].blueprint_path("ucla_roms", "low")
        )
        assert "forge_blueprint:shared" in caplog.text

    def test_collisions_and_entry_source(self, tmp_path):
        layered = self._stack(tmp_path)

        assert layered.collisions() == {"forge_blueprint:shared": ["top", "bottom"]}
        assert layered.entry_source("forge_blueprint", "shared") == "top"
        assert layered.entry_source("forge_blueprint", "top-only") == "top"
        assert layered.blueprint_source("forge", "shared") == "top"
        assert layered.blueprint_source("roms_marbl", "low") == "bottom"
        assert layered.entry_source("ucla_roms_blueprint", "low") == "bottom"
        # a kind built from the application's earlier name reads the same
        assert layered.entry_source("ucla_roms_blueprint", "low") == "bottom"
        with pytest.raises(KeyError, match=r"Blueprint \(forge\) 'nope'"):
            layered.entry_source("forge_blueprint", "nope")
        with pytest.raises(KeyError, match="not found in any catalog layer"):
            layered.blueprint_path("forge", "nope")

    def test_check_unique_is_stack_wide_for_blueprints(self, tmp_path):
        layered = self._stack(tmp_path)

        with pytest.raises(FileExistsError, match="bottom"):
            layered._check_unique("ucla_roms_blueprint", "low")
        with pytest.raises(FileExistsError, match="bottom"):
            layered._check_unique("ucla_roms_blueprint", "low")
        layered._check_unique("ucla_roms_blueprint", "fresh")

    def test_legacy_blueprints_concatenate_over_stores(self, tmp_path):
        top_root, bottom_root = tmp_path / "top", tmp_path / "bottom"
        _write_bp(top_root / "blueprints" / "B_x.yaml")
        _write_bp(bottom_root / "blueprints" / "y.forge_blueprint.yaml", "forge")
        layered = LayeredCatalog(
            [
                _catalog(top_root, label="top", allow_legacy_layout=True),
                _catalog(bottom_root, read_only=True, allow_legacy_layout=True),
            ]
        )

        assert [(a, n) for a, n, _ in layered.legacy_blueprints] == [
            ("ucla_roms", "x"),
            ("forge", "y"),
        ]

    def test_earlier_application_name_is_read_as_the_current_one(self, tmp_path):
        top_root, bottom_root = tmp_path / "top", tmp_path / "bottom"
        _write_bp(top_root / "blueprints" / "forge" / "f.yaml", "forge")
        low = _write_bp(bottom_root / "blueprints" / "ucla_roms" / "low.yaml")
        layered = LayeredCatalog(
            [_catalog(top_root, label="top"), _catalog(bottom_root, read_only=True)]
        )

        assert layered.blueprint_names("roms_marbl") == ["low"]
        assert layered.blueprint_path("roms_marbl", "low").samefile(low)
        assert layered.blueprint_dir("roms_marbl") == layered.top.blueprint_dir(
            "ucla_roms"
        )

    def test_union_names_are_sorted_like_the_other_unions(self, tmp_path):
        top_root, bottom_root = tmp_path / "top", tmp_path / "bottom"
        for n in ("m", "b"):
            _write_bp(top_root / "blueprints" / "forge" / f"{n}.yaml", "forge")
        for n in ("z", "a", "m"):
            _write_bp(bottom_root / "blueprints" / "forge" / f"{n}.yaml", "forge")
        layered = LayeredCatalog(
            [_catalog(top_root, label="top"), _catalog(bottom_root, read_only=True)]
        )

        # sorted and de-duplicated, not top-first-then-bottom
        assert layered.blueprint_names("forge") == ["a", "b", "m", "z"]
        assert layered.forge_blueprint_names == layered.blueprint_names("forge")


class TestCatalogBarBlueprintCount:
    def _bar(self):
        W = pytest.importorskip("ipywidgets")
        from cstar.wizard.ui.catalog_bar import CatalogBar

        return CatalogBar(W, on_reload=lambda _text: None)

    def test_status_counts_blueprints_across_applications(self, tmp_path):
        root = tmp_path / "cat"
        _write_bp(root / "blueprints" / "forge" / "f1.yaml", "forge")
        _write_bp(root / "blueprints" / "forge" / "f2.yaml", "forge")
        _write_bp(root / "blueprints" / "ucla_roms" / "r1.yaml")
        catalog = _catalog(root)

        bar = self._bar()
        bar.set_status_for(catalog)
        assert "3 blueprints" in bar._cat_status.value

    def test_layered_status_counts_the_union(self, tmp_path):
        top_root, bottom_root = tmp_path / "top", tmp_path / "bottom"
        _write_bp(top_root / "blueprints" / "forge" / "a.yaml", "forge")
        _write_bp(bottom_root / "blueprints" / "forge" / "a.yaml", "forge")
        _write_bp(bottom_root / "blueprints" / "ucla_roms" / "b.yaml")
        layered = LayeredCatalog(
            [_catalog(top_root, label="top"), _catalog(bottom_root, read_only=True)]
        )

        bar = self._bar()
        bar.set_status_for(layered)
        assert "2 blueprints" in bar._cat_status.value


def test_bundled_catalog_ships_the_wales_toy_ucla_roms_blueprint():
    """The bundled layer carries one UCLA-ROMS blueprint, `wales-toy`, as a file."""
    bundled = DomainCatalog(read_only=True)
    assert "wales-toy" in bundled.blueprint_names("ucla_roms")
    path = bundled.blueprint_path("ucla_roms", "wales-toy")
    assert path.name == "wales-toy.yaml" and path.is_file()
    assert "ucla_roms" in bundled.blueprint_applications


def test_wales_tutorial_blueprint_matches_the_bundled_copy():
    """docs/tutorials/wales_toy_blueprint.yaml is the bundled entry, byte for byte."""
    import cstar

    repo_root = Path(cstar.__file__).resolve().parents[1]
    tutorial = repo_root / "docs" / "tutorials" / "wales_toy_blueprint.yaml"
    bundled = DomainCatalog(read_only=True).blueprint_path("ucla_roms", "wales-toy")
    assert tutorial.read_text() == bundled.read_text()


# ---------------------------------------------------------------------------
# archived model specs (hidden from the wizard dropdown, still fully loadable)
# ---------------------------------------------------------------------------

_BUNDLED_ARCHIVED_MODELS = [
    "cson_roms-marbl_v0.1",
    "roms-marbl-0.10-default",
    "roms-marbl-0.11-default",
    "roms-marbl-0.3-default",
    "roms-marbl-0.4-default",
    "roms-marbl-0.5-default",
    "roms-marbl-0.6-default",
    "roms-marbl-0.7-default",
    "roms-marbl-0.8-default",
    "roms-marbl-0.9-default",
]


def _write_model(root: Path, name: str, text: str | None = None, **extra) -> Path:
    """Write ``specs/ModelSpec/<name>.yaml``: a copy of a bundled spec plus
    *extra* top-level keys, or *text* verbatim.
    """
    path = root / "specs" / "ModelSpec" / f"{name}.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    if text is None:
        base = yaml.safe_load(
            (
                _DEFAULT_CATALOG_ROOT / "specs/ModelSpec/roms-marbl-0.12-default.yaml"
            ).read_text()
        )
        text = yaml.safe_dump({**base, **extra})
    path.write_text(text)
    return path


class TestModelApplications:
    def test_bundled_gpu_specs_are_the_only_gpu_models(self):
        applications = DomainCatalog(read_only=True).model_applications
        default = ModelSpec.model_fields["application"].default
        assert applications["roms-marbl-gpu-0.2.0-default"] == "ucla_roms_gpu"
        assert applications["roms-marbl-gpu-0.3.1-default"] == "ucla_roms_gpu"
        assert applications["roms-marbl-0.17-default"] == default
        assert [n for n, a in applications.items() if a != default] == [
            "roms-marbl-gpu-0.2.0-default",
            "roms-marbl-gpu-0.3.1-default",
        ]
        assert sorted(applications) == DomainCatalog(read_only=True).model_names

    def test_specs_are_read_once_and_the_cache_follows_a_registration(
        self, isolated_catalog, tmp_path
    ):
        real = DomainCatalog.load_model_spec
        with patch.object(
            DomainCatalog, "load_model_spec", autospec=True, side_effect=real
        ) as load:
            first = isolated_catalog.model_applications
            assert isolated_catalog.model_applications == first
        assert load.call_count == len(first)
        new_spec = _write_model(
            tmp_path / "src", "my-gpu-model", application="ucla_roms_gpu"
        )
        isolated_catalog.register_model(new_spec)
        assert isolated_catalog.model_applications["my-gpu-model"] == "ucla_roms_gpu"

    def test_unreadable_spec_is_left_out(self, tmp_path):
        _write_model(tmp_path, "good")
        _write_model(tmp_path, "broken", text="not: [valid")
        catalog = DomainCatalog(catalog_root=tmp_path, suppress_validation=True)
        assert list(catalog.model_applications) == ["good"]


class TestArchivedModelNames:
    def test_bundled_archived_models_are_exactly_the_superseded_pins(self):
        bundled = DomainCatalog(read_only=True)
        assert bundled.archived_model_names == _BUNDLED_ARCHIVED_MODELS
        # archived specs stay listed and loadable
        for name in _BUNDLED_ARCHIVED_MODELS:
            assert name in bundled.model_names
            assert bundled.load_model_spec(name).archived is True
        assert bundled.load_model_spec("roms-marbl-0.12-default").archived is False

    def test_specs_are_not_read_at_scan_time(self, tmp_path):
        with patch.object(DomainCatalog, "load_model_spec") as load:
            catalog = DomainCatalog(read_only=True)
            _ = catalog.model_names
        load.assert_not_called()
        assert catalog._archived_model_names is None

    def test_registering_a_model_invalidates_the_cache(
        self, isolated_catalog, tmp_path
    ):
        assert isolated_catalog.archived_model_names == _BUNDLED_ARCHIVED_MODELS
        new_spec = _write_model(tmp_path / "src", "my-old-model", archived=True)
        isolated_catalog.register_model(new_spec)
        assert "my-old-model" in isolated_catalog.archived_model_names

    def test_unreadable_spec_counts_as_not_archived(self, tmp_path, caplog):
        _write_model(tmp_path, "good-archived", archived=True)
        _write_model(tmp_path, "broken", text="not: [valid")
        catalog = DomainCatalog(catalog_root=tmp_path, suppress_validation=True)
        with caplog.at_level(logging.DEBUG):
            assert catalog.archived_model_names == ["good-archived"]
        assert "broken" in catalog.model_names
        assert "Could not read model spec 'broken'" in caplog.text

    def test_spec_saved_from_an_archived_base_is_not_archived(self, isolated_catalog):
        base_path = isolated_catalog.model_path("roms-marbl-0.7-default")
        assert "roms-marbl-0.7-default" in isolated_catalog.archived_model_names
        settings = isolated_catalog.model_data("roms-marbl-0.7-default")[
            "model_settings"
        ]
        isolated_catalog.register_model_from_settings(
            "my-model", settings, base_path, description="m"
        )
        assert "my-model" in isolated_catalog.model_names
        assert "my-model" not in isolated_catalog.archived_model_names
        assert isolated_catalog.load_model_spec("my-model").archived is False

    def test_layered_winning_store_decides(self, tmp_path):
        top_root = tmp_path / "top"
        top_root.mkdir()
        # Shadows an archived bundled name with a non-archived spec.
        _write_model(top_root, "roms-marbl-0.3-default")
        _write_model(top_root, "user-archived", archived=True)
        top = DomainCatalog(
            catalog_root=top_root, suppress_validation=True, label="top"
        )
        bottom = DomainCatalog(read_only=True, label="bundled")
        layered = LayeredCatalog([top, bottom])

        expected = sorted(
            [n for n in _BUNDLED_ARCHIVED_MODELS if n != "roms-marbl-0.3-default"]
            + ["user-archived"]
        )
        assert layered.archived_model_names == expected
        assert "roms-marbl-0.3-default" in layered.model_names


# ---------------------------------------------------------------------------
# <Kind>/<name>.yaml spec files, and the legacy <Kind>/<name>/<File>.yaml
# ---------------------------------------------------------------------------
_INTEGRATION_CATALOG = Path(__file__).parents[3] / "integration_tests" / "catalog"
_LEGACY_STEMS = {
    "ModelSpec": "model",
    "DomainSpec": "Domain",
    "ForcingSpec": "Forcing",
    "OutputSpec": "Output",
    "CdrSpec": "Cdr",
}


def _write_spec(path: Path, data: dict | None = None) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(yaml.safe_dump(data or {"description": path.stem}))
    return path


def _write_legacy(root: Path, kind: str, name: str, suffix: str = ".yaml") -> Path:
    """Write ``<kind>/<name>/<File><suffix>`` in the legacy layout."""
    return _write_spec(
        root / kind / name / f"{_LEGACY_STEMS[kind]}{suffix}", {"description": name}
    )


def _no_deprecation_warning(build):
    """Return ``build()``, failing if it emits a CstarDeprecationWarning."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", CstarDeprecationWarning)
        return build()


class TestSpecLayout:
    def test_shipped_catalogs_are_in_the_current_layout(self):
        bundled = _no_deprecation_warning(lambda: DomainCatalog(read_only=True))
        assert bundled.legacy_specs == []
        assert bundled.model_names and bundled.domain_names
        test_layer = _no_deprecation_warning(
            lambda: DomainCatalog(
                catalog_root=_INTEGRATION_CATALOG,
                suppress_validation=True,
                read_only=True,
            )
        )
        assert test_layer.legacy_specs == []
        assert test_layer.domain_names == ["na-test-8x8"]
        assert test_layer.output_names == ["test-minimal"]

    def test_flat_files_of_every_kind_are_scanned(self, tmp_path, caplog):
        root = tmp_path / "cat"
        files = {
            kind: _write_spec(root / "specs" / kind / f"{kind.lower()}-a.yaml")
            for kind in _LEGACY_STEMS
        }
        dotted = _write_spec(root / "specs" / "DomainSpec" / "v0.1.x.yml")

        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            catalog = _no_deprecation_warning(lambda: _catalog(root))

        assert not caplog.records
        assert catalog.model_names == ["modelspec-a"]
        assert catalog.domain_names == ["domainspec-a", "v0.1.x"]
        assert catalog.forcing_names == ["forcingspec-a"]
        assert catalog.output_names == ["outputspec-a"]
        assert catalog.cdr_names == ["cdrspec-a"]
        assert catalog.model_path("modelspec-a").samefile(files["ModelSpec"])
        assert catalog.domain_path("domainspec-a").samefile(files["DomainSpec"])
        assert catalog.domain_path("v0.1.x").samefile(dotted)
        assert catalog.forcing_data("forcingspec-a") == {"description": "forcingspec-a"}
        assert catalog.cdr_data("cdrspec-a") == {"description": "cdrspec-a"}
        assert catalog.legacy_specs == []

    def test_missing_kind_directories_are_silent(self, tmp_path, caplog):
        root = tmp_path / "cat"
        _write_spec(root / "specs" / "ModelSpec" / "m.yaml")

        with caplog.at_level(logging.DEBUG, logger="cstar.catalog.domain_catalog"):
            catalog = _catalog(root)

        assert catalog.model_names == ["m"]
        assert catalog.domain_names == catalog.cdr_names == []
        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    def test_yaml_wins_over_yml_for_the_same_name(self, tmp_path):
        root = tmp_path / "cat"
        _write_spec(root / "specs" / "OutputSpec" / "x.yml", {"description": "yml"})
        _write_spec(root / "specs" / "OutputSpec" / "x.yaml", {"description": "yaml"})

        catalog = _catalog(root)

        assert catalog.output_names == ["x"]
        assert catalog.output_data("x") == {}  # description popped
        assert catalog._specs["OutputSpec"]["x"].suffix == ".yaml"

    def test_hidden_files_and_directories_are_skipped(self, tmp_path):
        root = tmp_path / "cat"
        _write_spec(root / "specs" / "ModelSpec" / ".hidden.yaml")
        _write_spec(root / "specs" / "ModelSpec" / "real.yaml")
        _write_spec(root / "OutputSpec" / ".hidden.yaml")
        _write_legacy(root, "DomainSpec", ".ipynb_checkpoints")

        catalog = _no_deprecation_warning(lambda: _catalog(root))

        assert catalog.model_names == ["real"]
        assert catalog.domain_names == []
        assert catalog.legacy_specs == []

    def test_removed_spec_layouts_are_refused_and_name_the_migration(self, tmp_path):
        root = tmp_path / "cat"
        old = {kind: _write_legacy(root, kind, f"old-{kind}") for kind in _LEGACY_STEMS}
        _write_spec(root / "specs" / "DomainSpec" / "new.yaml")

        with pytest.raises(CatalogLocationError) as exc:
            _catalog(root)

        message = str(exc.value)
        assert "removed in cstar-ocean 0.20.0" in message
        assert f"`cstar admin migrate-catalog {root.resolve()}`" in message
        for path in old.values():
            assert str(path.resolve().relative_to(root.resolve())) in message
        assert "by hand" not in message

    @pytest.mark.parametrize("kind", list(_LEGACY_STEMS))
    @pytest.mark.parametrize("form", ["flat", "directory"])
    def test_each_removed_spec_layout_is_refused_by_file(self, tmp_path, kind, form):
        root = tmp_path / "cat"
        if form == "flat":
            path = _write_spec(root / kind / "old.yaml")
        else:
            path = _write_legacy(root, kind, "old")

        with pytest.raises(CatalogLocationError) as exc:
            _catalog(root)

        assert str(path.resolve().relative_to(root.resolve())) in str(exc.value)
        assert "cstar admin migrate-catalog" in str(exc.value)

    def test_allow_legacy_layout_records_specs_but_does_not_serve_them(self, tmp_path):
        root = tmp_path / "cat"
        for kind in _LEGACY_STEMS:
            _write_legacy(root, kind, f"old-{kind}")
        yml = _write_legacy(root, "ForcingSpec", "old-yml", suffix=".yml")
        (root / "DomainSpec" / "old-DomainSpec" / "Assets").mkdir()
        _write_spec(root / "specs" / "DomainSpec" / "new.yaml")

        catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.domain_names == ["new"]
        assert catalog.model_names == catalog.forcing_names == []
        assert catalog.output_names == catalog.cdr_names == []
        with pytest.raises(KeyError):
            catalog.model_path("old-ModelSpec")
        assert {(k, n) for k, n, _ in catalog.legacy_specs} == {
            *((kind, f"old-{kind}") for kind in _LEGACY_STEMS),
            ("ForcingSpec", "old-yml"),
        }
        assert any(p.samefile(yml) for _, _, p in catalog.legacy_specs)
        # a returned list is a copy
        catalog.legacy_specs.clear()
        assert len(catalog.legacy_specs) == 6

    def test_a_remote_store_names_its_owner_as_the_one_to_migrate(
        self, tmp_path, monkeypatch
    ):
        root = tmp_path / "cat"
        _write_legacy(root, "ModelSpec", "old")
        catalog = _catalog(root, allow_legacy_layout=True)
        catalog._allow_legacy_layout = False
        monkeypatch.setattr(DomainCatalog, "_is_local", property(lambda self: False))

        with pytest.raises(CatalogLocationError) as exc:
            catalog._refuse_legacy_layout()

        message = str(exc.value)
        assert "removed in cstar-ocean 0.20.0" in message
        assert "owner of this catalog can move the files" in message
        assert "cstar admin migrate-catalog`" in message
        assert f"migrate-catalog {root.resolve()}" not in message

    def test_a_write_neither_serves_nor_refuses_a_file_that_appeared_later(
        self, tmp_path
    ):
        # The refusal belongs to loading: a write that has already happened is
        # not failed after the fact. The next load refuses the catalog.
        root = tmp_path / "cat"
        catalog = _catalog(root)
        _write_legacy(root, "OutputSpec", "late")

        catalog.register_output("o", {})

        assert "late" not in catalog.output_names
        assert "o" in catalog.output_names
        with pytest.raises(CatalogLocationError, match="OutputSpec/late"):
            _catalog(root)

    def test_a_removed_spec_with_a_current_name_is_marked_for_hand_removal(
        self, tmp_path
    ):
        root = tmp_path / "cat"
        loser = _write_legacy(root, "ModelSpec", "dup")
        flat = _write_spec(root / "specs" / "ModelSpec" / "dup.yml")
        winner = _write_legacy(root, "CdrSpec", "only-legacy")

        with pytest.raises(CatalogLocationError) as exc:
            _catalog(root)

        message = str(exc.value)
        loser_file = loser.resolve().relative_to(root.resolve())
        winner_file = winner.resolve().relative_to(root.resolve())
        assert f"{loser_file} (same name as a spec in specs/" in message
        assert str(winner_file) in message
        assert f"{winner_file} (same name" not in message

        catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.model_path("dup").samefile(flat)
        # found in a removed layout first, then the ignored ones
        assert [(k, n) for k, n, _ in catalog.legacy_specs] == [
            ("CdrSpec", "only-legacy"),
            ("ModelSpec", "dup"),
        ]
        assert catalog.legacy_specs[0][2].samefile(winner)
        assert catalog.legacy_specs[1][2].samefile(loser)

    def test_root_flat_files_are_legacy_and_rank_between_the_other_forms(
        self, tmp_path
    ):
        root = tmp_path / "cat"
        for kind in _LEGACY_STEMS:
            _write_spec(root / kind / f"flat-{kind}.yaml")
        _write_spec(root / "specs" / "ForcingSpec" / "both.yaml")
        shadowed = _write_spec(root / "ForcingSpec" / "both.yaml")
        flat_winner = _write_spec(root / "OutputSpec" / "two-legacy.yml")
        dir_loser = _write_legacy(root, "OutputSpec", "two-legacy")

        catalog = _catalog(root, allow_legacy_layout=True)

        # only specs/ is served
        assert catalog.model_names == []
        assert catalog.output_names == []
        assert catalog.forcing_names == ["both"]
        # a removed form that wins is listed first, then the ignored ones
        dups = [
            (k, n, p) for k, n, p in catalog.legacy_specs if n in ("both", "two-legacy")
        ]
        assert [(k, n) for k, n, _ in dups] == [
            ("OutputSpec", "two-legacy"),
            ("ForcingSpec", "both"),
            ("OutputSpec", "two-legacy"),
        ]
        assert dups[0][2].samefile(flat_winner)
        assert dups[1][2].samefile(shadowed)
        assert dups[2][2].samefile(dir_loser)

    def test_each_form_is_scanned_on_its_own(self, tmp_path, monkeypatch, caplog):
        root = tmp_path / "cat"
        legacy = _write_legacy(root, "ModelSpec", "old")
        _write_spec(root / "specs" / "ModelSpec" / "new.yaml")
        glob = DomainCatalog._fs_glob_dual

        def failing_specs_glob(self, directory, stem_pattern):
            if directory.parent.name == "specs":
                raise OSError("no such directory")
            return glob(self, directory, stem_pattern)

        monkeypatch.setattr(DomainCatalog, "_fs_glob_dual", failing_specs_glob)
        with caplog.at_level(logging.WARNING, logger="cstar.catalog.domain_catalog"):
            catalog = _catalog(root, allow_legacy_layout=True)

        assert catalog.model_names == []
        [(_, _, path)] = catalog.legacy_specs
        assert path.samefile(legacy)
        assert any("no such directory" in r.getMessage() for r in caplog.records)

    def test_initialize_from_copies_the_specs_tree(self, tmp_path):
        root = tmp_path / "cat"
        catalog = _no_deprecation_warning(
            lambda: DomainCatalog(catalog_root=root, initialize_catalog_from="local")
        )

        bundled = DomainCatalog(read_only=True)
        assert catalog.model_names == bundled.model_names
        assert catalog.domain_names == bundled.domain_names
        assert {p.name for p in root.iterdir()} == {"specs"}
        assert catalog.model_path(bundled.model_names[0]).parent == (
            catalog.specs_dir / "ModelSpec"
        )

    def test_spec_entry_name(self, tmp_path):
        assert spec_entry_name(tmp_path / "specs" / "ModelSpec" / "m.yaml") == "m"
        assert spec_entry_name(tmp_path / "specs" / "ModelSpec" / "model.yaml") == (
            "model"
        )
        assert spec_entry_name(tmp_path / "ModelSpec" / "m.yaml") == "m"
        assert spec_entry_name(tmp_path / "ModelSpec" / "m" / "model.yml") == "m"
        assert spec_entry_name(tmp_path / "DomainSpec" / "d" / "Domain.yaml") == "d"
        # a flat entry that happens to share a legacy file name is its stem
        assert spec_entry_name(tmp_path / "ModelSpec" / "model.yaml") == "model"
        # a legacy file name under another kind's directory is just a stem
        assert spec_entry_name(tmp_path / "DomainSpec" / "x" / "model.yaml") == "model"

    def test_writers_write_one_file_per_entry(self, tmp_path):
        root = tmp_path / "cat"
        catalog = _catalog(root)

        catalog.register_output("o", {"k": 1})
        catalog.register_forcing("f", {"initial_conditions": {}, "forcing": {}})
        catalog.register_cdr("c", mode="none")
        catalog.register_domain_from_dict("d", {"grid_name": "d"})

        assert sorted(str(p.relative_to(root)) for p in root.rglob("*")) == [
            "specs",
            "specs/CdrSpec",
            "specs/CdrSpec/c.yaml",
            "specs/DomainSpec",
            "specs/DomainSpec/d.yaml",
            "specs/ForcingSpec",
            "specs/ForcingSpec/f.yaml",
            "specs/OutputSpec",
            "specs/OutputSpec/o.yaml",
        ]

    def test_writers_refuse_a_name_held_by_a_removed_layout_file(self, tmp_path):
        root = tmp_path / "cat"
        legacy = _write_legacy(root, "OutputSpec", "taken")
        catalog = _catalog(root, allow_legacy_layout=True)

        catalog.register_output("taken", {})

        # the removed-layout file is not served, so the name is free; the
        # new file lands in specs/ and the old one is left alone
        assert (root / "specs" / "OutputSpec" / "taken.yaml").exists()
        assert legacy.is_file()

    def test_register_model_takes_a_spec_file(self, tmp_path):
        catalog = _catalog(tmp_path / "cat")
        flat = _write_model(tmp_path / "src", "from-flat")
        legacy = _write_spec(
            tmp_path / "other" / "ModelSpec" / "from-legacy" / "model.yaml",
            yaml.safe_load(flat.read_text()),
        )

        catalog.register_model(flat)
        catalog.register_model(legacy)

        assert catalog.model_names == ["from-flat", "from-legacy"]
        for name in catalog.model_names:
            assert catalog.model_path(name) == (
                catalog.specs_dir / "ModelSpec" / f"{name}.yaml"
            )
        assert catalog.legacy_specs == []
        with pytest.raises(ValueError, match="model spec .yaml file"):
            catalog.register_model(legacy.parent)

    def test_copy_writes_one_file_per_entry(self, tmp_path):
        src_root = tmp_path / "src"
        _write_domain(src_root, "d")
        _write_model(src_root, "m")
        source = _catalog(src_root)
        target = _catalog(tmp_path / "target")

        source.copy_domain("d", target)
        source.copy_model("m", target)

        assert target.domain_path("d") == target.specs_dir / "DomainSpec" / "d.yaml"
        assert target.model_path("m") == target.specs_dir / "ModelSpec" / "m.yaml"
        assert not (target.catalog_root / "DomainSpec").exists()
        assert target.legacy_specs == []

    def test_layered_legacy_specs_span_the_layers(self, tmp_path):
        top_root = tmp_path / "top"
        bottom_root = tmp_path / "bottom"
        top_legacy = _write_legacy(top_root, "OutputSpec", "top-old")
        bottom_legacy = _write_legacy(bottom_root, "DomainSpec", "bottom-old")
        _write_domain(bottom_root, "bottom-new")
        top = _catalog(top_root, label="top", allow_legacy_layout=True)
        bottom = _catalog(
            bottom_root, read_only=True, label="shared", allow_legacy_layout=True
        )
        layered = LayeredCatalog([top, bottom])

        assert [(k, n) for k, n, _ in layered.legacy_specs] == [
            ("OutputSpec", "top-old"),
            ("DomainSpec", "bottom-old"),
        ]
        assert layered.legacy_specs[0][2].samefile(top_legacy)
        assert layered.legacy_specs[1][2].samefile(bottom_legacy)
        # a removed-layout file is not served, so its name is not taken
        assert layered.domain_names == ["bottom-new"]
        with pytest.raises(FileExistsError, match="shared"):
            layered.register_domain_from_dict("bottom-new", {"grid_name": "x"})
        assert not (top_root / "specs" / "DomainSpec").exists()


_GITHUB_CATALOG = "https://github.com/CWorthy-ocean/cstar-forge/tree/main/cat"


class _QuietHandler(http.server.SimpleHTTPRequestHandler):
    """Static file handler that does not log requests."""

    def log_message(self, format: str, *args: object) -> None:
        """Stay silent."""


@pytest.fixture
def catalog_server(tmp_path: Path) -> Iterator[str]:
    """Serve a copy of the bundled catalog over loopback http; yield its URL."""
    served = tmp_path / "srv"
    shutil.copytree(_DEFAULT_CATALOG_ROOT, served / "cat")
    handler = functools.partial(_QuietHandler, directory=str(served))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}/cat"
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


class TestCatalogUrlsFromTheEnvironment:
    """`CSTAR_CATALOG` URLs are read whole, and a plain http store works."""

    def test_stack_reads_a_github_url_as_one_read_only_store(
        self, monkeypatch, tmp_path
    ):
        """A GitHub URL after a local entry is one read-only store, not split."""
        local = tmp_path / "mine"
        local.mkdir()
        monkeypatch.setenv(
            "CSTAR_CATALOG", os.pathsep.join([str(local), _GITHUB_CATALOG])
        )
        real_filesystem = fsspec.filesystem
        calls: list[tuple] = []

        def fake_filesystem(protocol, *args, **kwargs):
            if protocol != "github":
                return real_filesystem(protocol, *args, **kwargs)
            calls.append((protocol, kwargs))
            instance = mock.MagicMock()
            instance.protocol = "github"
            instance.exists = lambda _path: False
            instance.ls = lambda _path, detail=False: []
            instance.glob = lambda _pattern: []
            return instance

        with patch(
            "cstar.catalog.domain_catalog.fsspec.filesystem",
            side_effect=fake_filesystem,
        ):
            stack = default_catalog_stack()

        assert [s.read_only for s in stack.stores] == [False, True, True]
        assert stack.stores[0].catalog_root == local.resolve()
        assert calls == [
            ("github", dict(org="CWorthy-ocean", repo="cstar-forge", sha="main"))
        ]
        assert stack.stores[1].catalog_root == Path("cat")
        assert stack.stores[2].catalog_root == _DEFAULT_CATALOG_ROOT.resolve()

    @pytest.mark.parametrize(
        ("url", "match"),
        [
            ("https://", "no host"),
            ("http://:8080/cat", "no host"),
            ("https://host/cat?token=abc", "query or fragment"),
            ("https://host/cat#top", "query or fragment"),
        ],
    )
    def test_http_store_refuses_a_url_it_cannot_serve(self, url, match):
        """A URL with no host, or with a query or fragment, is refused up front."""
        with pytest.raises(ValueError, match=match):
            DomainCatalog(catalog_root=url, suppress_validation=True)

    def test_user_catalog_root_refuses_a_url_first(self, monkeypatch):
        """A URL cannot be the writable first entry."""
        for url in ("https://github.com/o/r", "http://host:8080/cat"):
            monkeypatch.setenv("CSTAR_CATALOG", url)
            with pytest.raises(ValueError, match="URL"):
                user_catalog_root()

    def test_local_directory_named_like_http_is_a_writable_store(
        self, monkeypatch, tmp_path
    ):
        """A directory called ``httpdocs`` is local, not a URL."""
        (tmp_path / "httpdocs").mkdir()
        monkeypatch.chdir(tmp_path)
        for root in ("httpdocs", str(tmp_path / "httpdocs")):
            cat = DomainCatalog(catalog_root=root, suppress_validation=True)
            assert cat._is_local
            assert cat.read_only is False
            assert cat.catalog_root == (tmp_path / "httpdocs").resolve()

    def test_http_store_matches_the_local_copy(self, catalog_server):
        """An http store lists the same specs and blueprints as the files it serves."""
        remote = DomainCatalog(catalog_root=catalog_server, suppress_validation=True)
        local = DomainCatalog(
            catalog_root=_DEFAULT_CATALOG_ROOT, suppress_validation=True
        )

        assert remote.read_only is True
        assert not remote._is_local
        assert remote.catalog_root == Path("cat")
        assert remote.label == catalog_server
        assert {k: sorted(v) for k, v in remote._specs.items()} == {
            k: sorted(v) for k, v in local._specs.items()
        }
        assert {k: sorted(v) for k, v in remote._blueprints.items()} == {
            k: sorted(v) for k, v in local._blueprints.items()
        }

    def test_http_store_file_urls_fetch_the_file(self, catalog_server):
        """`_remote_file_url` gives the server's own URL for a blueprint."""
        remote = DomainCatalog(catalog_root=catalog_server, suppress_validation=True)
        application = sorted(remote._blueprints)[0]
        name = sorted(remote._blueprints[application])[0]
        path = remote._blueprints[application][name]

        url = remote._remote_file_url(path)

        assert url == f"{catalog_server.rsplit('/cat', 1)[0]}/{path.as_posix()}"
        assert url.startswith(f"{catalog_server}/blueprints/")
        local_file = _DEFAULT_CATALOG_ROOT / path.relative_to("cat")
        with urllib.request.urlopen(url) as response:
            assert response.read() == local_file.read_bytes()

    def test_stack_reads_an_http_layer(self, monkeypatch, tmp_path, catalog_server):
        """An http entry after a local one is a read-only layer that can be read."""
        mine = tmp_path / "mine"
        mine.mkdir()
        monkeypatch.setenv(
            "CSTAR_CATALOG", os.pathsep.join([str(mine), catalog_server])
        )

        stack = default_catalog_stack()

        assert [s.read_only for s in stack.stores] == [False, True, True]
        assert not stack.stores[1]._is_local
        assert stack.domain_data("wio-toy")
