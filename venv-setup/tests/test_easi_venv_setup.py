import importlib.util
import sys
from pathlib import Path

SCRIPT = Path(__file__).parents[1] / "easi-venv-setup.py"
spec = importlib.util.spec_from_file_location("easi_venv_setup", SCRIPT)
assert spec and spec.loader
setup = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = setup
spec.loader.exec_module(setup)


def test_canonicalize():
    assert setup.canonicalize("Dask_Core") == "dask-core"


def test_no_binary_arguments(tmp_path: Path):
    path = tmp_path / "no-binary.txt"
    path.write_text("# comment\n--no-binary GDAL\n--no-binary rasterio\n", encoding="utf-8")
    assert setup.no_binary_arguments([path]) == [
        "--no-binary", "GDAL", "--no-binary", "rasterio"
    ]


def test_parse_resolved_packages():
    output = "Resolved 2 packages\n + dask==2026.1.0\n + distributed==2026.1.0\n"
    assert setup.parse_resolved_packages(output) == [
        "dask==2026.1.0", "distributed==2026.1.0"
    ]


def test_discovery_validates_explicit_files(tmp_path: Path):
    missing = tmp_path / "missing.txt"
    try:
        setup.discover_constraint_files(
            policy="latest",
            no_system_constraints=True,
            no_pip_overrides=True,
            extra_constraints=(missing,),
            extra_overrides=(),
        )
    except FileNotFoundError:
        pass
    else:
        raise AssertionError("Missing constraint file was not rejected")


def test_discovery_adds_explicit_files(tmp_path: Path):
    constraint = tmp_path / "constraints.txt"
    override = tmp_path / "overrides.txt"
    constraint.write_text("dask>=2025\n", encoding="utf-8")
    override.write_text("dask==2026.1.0\n", encoding="utf-8")

    _, _, constraints, overrides = setup.discover_constraint_files(
        policy="latest",
        no_system_constraints=True,
        no_pip_overrides=True,
        extra_constraints=(constraint,),
        extra_overrides=(override,),
    )

    assert constraint.resolve() in constraints
    assert override.resolve() in overrides


def test_system_policy_ignores_discovered_general_files(tmp_path: Path, monkeypatch):
    monkeypatch.setattr(setup, "_existing_files", lambda *args, **kwargs: [])
    no_binary, gdal_pinned, constraints, overrides = setup.discover_constraint_files(
        policy="system",
        no_system_constraints=False,
        no_pip_overrides=False,
        extra_constraints=(),
        extra_overrides=(),
    )
    assert no_binary == []
    assert gdal_pinned == []
    assert constraints == []
    assert overrides == []
