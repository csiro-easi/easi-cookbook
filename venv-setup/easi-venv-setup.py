#!/usr/bin/env python3
"""Create lightweight, EASI-compatible virtual environments using uv.

This module provides both a Click CLI and importable Python API.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shutil
import subprocess
import sys
import sysconfig
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Sequence

import click
from click.core import ParameterSource

logger = logging.getLogger("easi-venv-setup")

DEFAULT_BASE: Path = Path.home() / "venvs"


@dataclass
class SetupConfig:
    """Configuration for virtual environment creation."""

    packages: tuple[str, ...] = ()
    editable: tuple[str, ...] = ()
    name: str = "myvenv"
    base: Path = DEFAULT_BASE
    constraints: tuple[Path, ...] = ()
    overrides: tuple[Path, ...] = ()
    policy: str = "latest"
    no_system_constraints: bool = False
    no_system_overrides: bool = False
    torch_backend: str = "cpu"
    install_kernel: bool = False
    display_name: str | None = None
    dry_run: bool = False
    verbose: bool = False

    def __post_init__(self) -> None:
        # Resolve editable paths to absolute so they are canonical everywhere
        # (info file, CLI args reconstruction, create_environment).
        self.editable = tuple(
            str(Path(e).expanduser().resolve()) for e in self.editable
        )


@dataclass
class EnvironmentResult:
    """Result returned by the importable setup API."""

    environment: Path
    resolved: dict[str, str] = field(default_factory=dict)
    installed: dict[str, str] = field(default_factory=dict)
    constraints: list[Path] = field(default_factory=list)
    overrides: list[Path] = field(default_factory=list)


def canonicalize(name: str) -> str:
    """Normalize a distribution name according to PEP 503."""
    return re.sub(r"[-_.]+", "-", name).lower()


def _existing_files(paths: Iterable[os.PathLike[str] | str], error_on_missing: bool = False) -> list[Path]:
    """Return unique, readable regular files from an iterable of paths."""
    found: list[Path] = []
    seen: set[Path] = set()
    if isinstance(paths, (str, os.PathLike)):
        paths = (paths,)
    for raw in paths:
        path = Path(raw).expanduser().resolve()
        if path in seen:
            continue
        seen.add(path)
        if path.is_file():
            found.append(path)
        elif error_on_missing:
            raise FileNotFoundError(f"File not found or unreadable: {path}")
    return found


def discover_constraint_files(*, policy: str, no_system_constraints: bool,
                             no_system_overrides: bool,
                             extra_constraints: Sequence[Path],
                             extra_overrides: Sequence[Path]) -> tuple[list[Path], list[Path], list[Path], list[Path]]:
    """Discover no-binary, gdal-pinned, constraints, and overrides files."""

    # Always discovered if available
    no_binary = _existing_files(("/conf/no-binary.txt", "/opt/no-binary.txt"))
    gdal_pinned = _existing_files(("/conf/constraints-gdal.txt", "/opt/constraints-gdal.txt"))
    constraints: list[Path] = []
    overrides: list[Path] = []

    # If files exist assume they are there for a reason and assume they were used
    # to build the system (else set --no-system-* flags ad extra_* paths as appropriate)
    # Policy=system uses a freeze of the system pkgs so image constraints/overrides files are not needed
    if policy == "latest":
        if not no_system_constraints:
            constraints.extend(_existing_files(Path("/conf").glob("constraints*.txt")))
            constraints.extend(_existing_files(Path("/opt").glob("constraints*.txt")))

        if not no_system_overrides:
            overrides.extend(_existing_files(Path("/conf").glob("overrides*.txt")))
            overrides.extend(_existing_files(Path("/opt").glob("overrides*.txt")))

    # Add user constraints and overrides, and deduplicate
    constraints.extend(_existing_files(extra_constraints, error_on_missing=True))
    overrides.extend(_existing_files(extra_overrides, error_on_missing=True))
    constraints = _deduplicate(constraints)
    overrides = _deduplicate(overrides)

    # Remove possible duplicate gdal constraint
    for path in gdal_pinned:
        if path in constraints:
            constraints.remove(path)

    logger.debug(f"Discovered no-binary files: {no_binary}")
    logger.debug(f"Discovered gdal-pinned files: {gdal_pinned}")
    logger.debug(f"Discovered constraint files: {constraints}")
    logger.debug(f"Discovered override files: {overrides}")
    return no_binary, gdal_pinned, constraints, overrides


def _deduplicate(paths: Sequence[Path]) -> list[Path]:
    """Deduplicate paths while preserving order."""
    result: list[Path] = []
    seen: set[Path] = set()
    for path in paths:
        resolved = path.expanduser().resolve()
        if resolved not in seen:
            seen.add(resolved)
            result.append(resolved)
    return result


def find_image_name() -> str:
    """Find the image name that is being used"""
    return os.environ.get("JUPYTER_IMAGE", "Unknown")


def _config_to_cli_args(config: "SetupConfig") -> list[str]:
    """Reconstruct the CLI argument list from a SetupConfig."""
    args = ["python3", "easi-venv-setup.py", "--name", config.name]
    if config.base.expanduser().resolve() != DEFAULT_BASE.expanduser().resolve():
        args += ["--base", str(config.base)]
    for pkg in config.packages:
        args += ["--packages", pkg]
    for ed in config.editable:
        args += ["--editable", str(ed)]
    for c in config.constraints:
        args += ["--constraints", str(c)]
    for o in config.overrides:
        args += ["--overrides", str(o)]
    args += ["--policy", config.policy]
    if config.no_system_constraints:
        args.append("--no-system-constraints")
    if config.no_system_overrides:
        args.append("--no-system-overrides")
    if config.torch_backend != "cpu":
        args += ["--torch-backend", config.torch_backend]
    if config.install_kernel:
        args.append("--install-kernel")
    if config.display_name is not None:
        args += ["--display-name", config.display_name]
    return args


def write_venv_info(environment: Path, config: "SetupConfig") -> None:
    """Write or update the venv info file inside the environment directory."""
    info_path = environment / "easi-venv-info.json"
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    created_at = now
    if info_path.exists():
        try:
            existing = json.loads(info_path.read_text(encoding="utf-8"))
            created_at = existing.get("created_at", now)
        except (json.JSONDecodeError, OSError):
            pass

    info = {
        "image": find_image_name(),
        "created_at": created_at,
        "updated_at": now,
        "command": " ".join(_config_to_cli_args(config)),
        "config": {
            "packages": list(config.packages),
            "editable": [str(p) for p in config.editable],
            "name": config.name,
            "base": str(config.base),
            "constraints": [str(p) for p in config.constraints],
            "overrides": [str(p) for p in config.overrides],
            "policy": config.policy,
            "no_system_constraints": config.no_system_constraints,
            "no_system_overrides": config.no_system_overrides,
            "torch_backend": config.torch_backend,
            "install_kernel": config.install_kernel,
            "display_name": config.display_name,
        },
    }
    info_path.write_text(json.dumps(info, indent=2) + "\n", encoding="utf-8")
    logger.info(f"Venv info written to {info_path}")


def read_venv_info(environment: Path) -> dict | None:
    """Read the venv info file from the environment directory.

    Returns None if the file does not exist (e.g. venv was created before info
    tracking was added, or was created outside this script).
    """
    info_path = environment / "easi-venv-info.json"
    if not info_path.exists():
        logger.warning(
            f"No venv info file found at {info_path}. "
            "The venv may not have been created by this script, or was created before info tracking was added."
        )
        return None
    return json.loads(info_path.read_text(encoding="utf-8"))


def find_base_python() -> Path:
    """Find the system/base Python executable used by EASI."""
    candidates = (Path("/env/bin/python"), Path("/env/bin/python3"), Path(sys.executable))
    for candidate in candidates:
        if candidate.is_file():
            logger.debug(f"Found base Python executable: {candidate}")
            return candidate  # do not resolve to avoid symlink issues with venvs
    raise FileNotFoundError("Could not locate the base/system Python executable")


def find_base_site_packages(base_python: Path) -> Path | None:
    """Find the base interpreter's site-packages directory."""
    # If this is the same interpreter as base_python, we can use sysconfig directly
    if base_python.resolve() == Path(sys.executable).resolve():
        candidate = sysconfig.get_paths()["purelib"]
        if candidate:
            candidate = Path(candidate).resolve()
            if candidate.is_dir():
                return candidate
    # Otherwise, run a subprocess to get the site-packages path
    return find_venv_site_packages(base_python)


def find_venv_site_packages(venv_python: Path) -> Path:
    """Find the venv interpreter's site-packages directory."""
    code = "import sysconfig; print(sysconfig.get_paths().get('purelib', ''))"
    completed = _run([str(venv_python), "-c", code], capture=True, loglevel=None)
    candidate = completed.stdout.strip()
    if candidate:
        candidate = Path(candidate).resolve()
        if candidate.is_dir():
            return candidate
    raise RuntimeError(f"Could not determine site-packages for {venv_python}")


def freeze_base_environment(base_python: Path, *, write_constraint_file: bool = False) -> tuple[dict[str, str], Path | None]:
    """Freeze the base environment for comparison and optional constraints."""
    completed = _run(
        ["uv", "pip", "freeze", "--python", str(base_python), "--color=never"],
        capture=True,
        loglevel=None,
    )

    frozen: dict[str, str] = {}  # {"package": "version", ...}
    for raw in completed.stdout.splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or " @ " in line or line.startswith("-e "):
            continue
        match = re.match(r"^([A-Za-z0-9][A-Za-z0-9_.-]*)==([^;\s]+)$", line)
        if not match:
            logger.warning(f"Ignoring freeze entry that cannot be exact-pinned: {line}")
            continue
        normalized, version = canonicalize(match.group(1)), match.group(2)
        frozen[normalized] = version

    constraint_path: Path | None = None
    if write_constraint_file:
        constraint_path = Path(tempfile.gettempdir()) / f"easi-system-freeze-{os.getpid()}.txt"
        constraint_path.write_text("\n".join(f"{pkg}=={ver}" for pkg, ver in frozen.items()) + ("\n" if frozen else ""), encoding="utf-8")
        logger.info(f"Generated system freeze constraint: {constraint_path}")

    return (frozen, constraint_path)


def _run(command: Sequence[str], *, capture: bool = False, loglevel: int|None = logging.INFO) -> subprocess.CompletedProcess[str]:
    """Run a subprocess with consistent logging and errors."""
    if loglevel:
        logger.log(loglevel, f"+ {' '.join(command)}")
    return subprocess.run(command, check=True, capture_output=capture, text=True)


def parse_resolved_packages(output: str) -> dict[str, str]:
    """Parse uv resolved or dry-run package lines."""
    resolved: list[str] = []  # ["package==version", ...]
    patterns = (
        r"^\s*[+]\s+([A-Za-z0-9_.-]+(?:\[[^]]+\])?==[^\s]+)",
        r"^\s*Would\s+install\s+(.+)$",
    )
    for line in output.splitlines():
        for pattern in patterns:
            match = re.match(pattern, line, re.IGNORECASE)
            if not match:
                continue
            value = match.group(1)
            if pattern.startswith("^\\s*Would"):
                resolved.extend(token for token in value.split() if "==" in token)
            else:
                resolved.append(value)
            break
    # Canonicalize the resolved package versions into a dict {"package": "version", ...}
    pkg_ver = {canonicalize(pkg): ver for pkg, ver in (xx.split("==") for xx in _deduplicate_strings(resolved))}
    return pkg_ver


def _deduplicate_strings(values: Iterable[str]) -> list[str]:
    return list(dict.fromkeys(values))


def no_binary_arguments(paths: Sequence[Path]) -> list[str]:
    """Translate no-binary option files into uv command arguments."""
    arguments: list[str] = []
    for path in paths:
        for raw in path.read_text(encoding="utf-8").splitlines():
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            if line.startswith("--no-binary"):
                parts = line.split()
                if len(parts) == 2:
                    arguments.extend(["--no-binary", parts[1]])
                else:
                    logger.warning(f"Ignoring malformed no-binary entry in {path}: {line}")
            else:
                logger.warning(f"Ignoring unsupported no-binary entry in {path}: {line}")
    return arguments


def create_environment(config: SetupConfig) -> EnvironmentResult:
    """Create or update an EASI virtual environment.

    Args:
        config: Setup configuration (see SetupConfig).

    Returns:
        EnvironmentResult with paths and package lists.

    Raises:
        RuntimeError: If uv or the resolution fails.
        FileNotFoundError: If explicit files or Python executables are missing.
    """

    if config.verbose:
        logging.basicConfig(level=logging.DEBUG, format="%(levelname)s %(name)s: %(message)s")
    else:
        logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    if config.policy not in {"latest", "system"}:
        raise ValueError("policy must be 'latest' or 'system'")
    if not config.packages and not config.editable:
        raise ValueError("At least one package or editable project is required")

    # Identify the uv executable and base Python interpreter
    uv = shutil.which("uv")
    if uv is None:
        raise RuntimeError("uv was not found on PATH")

    base_python = find_base_python()
    base_site_packages = find_base_site_packages(base_python)

    # Create the virtual environment if it does not exist
    environment = config.base.expanduser().resolve() / config.name
    config.base.mkdir(parents=True, exist_ok=True)
    if not environment.is_dir():
        logger.info(f"Creating virtual environment {environment}")
        _run([uv, "venv", "--system-site-packages", str(environment)])

    venv_python = environment / "bin" / "python"
    venv_site_packages = find_venv_site_packages(venv_python)

    # Write a .pth file in the venv site-packages to include the base site-packages
    # Venv python interpreter will use to find packages installed in the base environment
    # Uv might not use it for resolution, hence this script to resolve against the base environment
    pth = venv_site_packages / "base_venv.pth"
    if pth.exists():
        pth.unlink()
    pth.write_text(str(base_site_packages) + "\n", encoding="utf-8")

    # Discover constraint and override files
    no_binary, gdal_pinned, constraints, overrides = discover_constraint_files(
        policy=config.policy,
        no_system_constraints=config.no_system_constraints,
        no_system_overrides=config.no_system_overrides,
        extra_constraints=config.constraints,
        extra_overrides=config.overrides,
    )

    # Santitise any editable paths to absolute paths and check they exist
    editable: list[Path] = []
    for ed in config.editable:
        path = Path(ed).expanduser().resolve()
        if not path.is_dir():
            raise FileNotFoundError(f"Editable project path does not exist: {path}")
        editable.append(path)

    # Get freeze of base environment
    frozen, freeze_constraint = freeze_base_environment(base_python, write_constraint_file=config.policy == "system")

    # Select active constraints based on policy and freeze
    active_constraints: list[Path] = []
    if config.policy == "latest":
        active_constraints = [*gdal_pinned, *constraints]  # gdal included even if user did not request it (as per no-binary)
    elif config.policy == "system" and freeze_constraint is not None:
        active_constraints = [freeze_constraint]

    # Dry run resolution to determine what would be installed
    command = [uv, "pip", "install", "--dry-run", "--python", str(venv_python),
               "--system-certs", "--no-build-isolation",
               f"--torch-backend={config.torch_backend}", "--color=never"]
    command.extend(no_binary_arguments(no_binary))
    for path in active_constraints:
        command.extend(["-c", str(path)])
    for path in overrides:
        command.extend(["--override", str(path)])
    for path in editable:
        command.extend(["-e", str(path)])
    command.extend(config.packages)

    logger.info("Resolving dependencies")
    try:
        resolved_process = _run(command, capture=True, loglevel=logging.DEBUG)
    except subprocess.CalledProcessError as exc:
        detail = "\n".join(part for part in (exc.stdout, exc.stderr) if part)
        raise RuntimeError(f"Dependency resolution failed:\n{detail}") from exc

    resolution_output = "\n".join(part for part in (resolved_process.stdout, resolved_process.stderr) if part)
    resolved = parse_resolved_packages(resolution_output)
    logger.debug(f"Resolved packages: {resolved}")

    # Return the resolved packages if dry-run mode is enabled
    # Should we canonicalize the resolved packages here? They are already canonicalized in parse_resolved_packages
    if config.dry_run:
        return EnvironmentResult(environment, resolved, {}, active_constraints, overrides)

    # Compare resolved packages with frozen base environment and install any new or upgraded packages
    extra: dict[str, str] = {}
    for package, version in resolved.items():
        if package in frozen and frozen[package] == version:
            logger.info(f"  skip    {package}=={version} (exact version already in system)")
        elif package in frozen:
            logger.info(f"  upgrade {package}=={version} (system has {frozen[package]})")
            extra[package] = version
        else:
            logger.info(f"  new     {package}=={version}")
            extra[package] = version

    # Install any new or upgraded packages and editable projects into the virtual environment (deps are already resolved)
    if extra or config.editable:
        command = [uv, "pip", "install", "--no-deps", "--python", str(venv_python),
                           "--system-certs", "--no-build-isolation",
                           f"--torch-backend={config.torch_backend}", "--color=never"]
        command.extend(no_binary_arguments(no_binary))
        for path in overrides:
            command.extend(["--override", str(path)])
        for path in editable:
            command.extend(["-e", str(path)])
        command.extend(f"{name}=={version}" for name, version in extra.items())
        _run(command, loglevel=logging.DEBUG)
    else:
        logger.info("No new or upgraded packages to install")

    # Register a Jupyter kernel for the virtual environment
    if config.install_kernel:
        jupyter = shutil.which("jupyter")
        if jupyter:
            installed = _run([jupyter, "kernelspec", "list", "--json"], capture=True, loglevel=None)
            try:
                specs = json.loads(installed.stdout).get("kernelspecs", {})
            except json.JSONDecodeError:
                specs = {}
            if config.name not in specs:
                display = config.display_name or config.name
                _run([str(venv_python), "-m", "ipykernel", "install", "--user", "--name", config.name,
                      "--display-name", display])

    write_venv_info(environment, config)
    logger.info(f"Done. Activate with: source {environment}/bin/activate")
    return EnvironmentResult(environment, resolved, extra, active_constraints, overrides)


@click.command(context_settings={"help_option_names": ["-h", "--help"]})
@click.pass_context
@click.option("--packages", "-p", "packages", multiple=True, help="Package requirement; repeat for multiple packages.")
@click.option("--editable", "-e", "editable", multiple=True, help="Editable project path; repeat for multiple projects.")
@click.option("--name", default="myvenv", show_default=True, help="Virtual environment name.")
@click.option("--base", type=click.Path(path_type=Path), default=None, help=f"Venv base directory (default: {DEFAULT_BASE}).")
@click.option("--constraints", multiple=True, type=click.Path(path_type=Path), help="Additional constraint file; repeatable.")
@click.option("--overrides", multiple=True, type=click.Path(path_type=Path), help="Additional override file; repeatable.")
@click.option("--policy", type=click.Choice(["latest", "system"]), default="latest", show_default=True)
@click.option("--no-system-constraints", is_flag=True, help="Exclude discovered image constraints.")
@click.option("--no-system-overrides", is_flag=True, help="Exclude discovered image overrides.")
@click.option("--torch-backend", default="cpu", show_default=True)
@click.option("--install-kernel", is_flag=True, help="Register a Jupyter kernel.")
@click.option("--display-name", default=None, help="Jupyter kernel display name (default: same as --name).")
@click.option("--dry-run", is_flag=True, help="Resolve dependencies without installing.")
@click.option("--verbose", is_flag=True, help="Enable debug logging.")
@click.option("--update", is_flag=True,
              help="Re-run using the saved config from the venv info file. "
                   "List options (--packages, --editable, --constraints, --overrides) are appended to the saved values. "
                   "All other options override the saved values only when explicitly provided.")
def cli(ctx, packages, editable, name, base, constraints, overrides, policy,
        no_system_constraints, no_system_overrides, torch_backend,
        install_kernel, display_name, dry_run, verbose, update):
    """Create or update an EASI virtual environment."""
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(levelname)s %(name)s: %(message)s" if verbose else "%(levelname)s: %(message)s",
    )
    resolved_base = base.expanduser().resolve() if base else DEFAULT_BASE

    if update:
        environment = resolved_base / name
        saved_info = read_venv_info(environment)
        saved = saved_info["config"] if saved_info else {}

        if saved_info:
            saved_image = saved_info.get("image", "Unknown")
            current_image = find_image_name()
            if saved_image != current_image:
                logger.warning(
                    f"Image mismatch: venv was built against '{saved_image}' but current image is '{current_image}'. "
                    "Dependency resolution may differ — proceed with caution."
                )

        # Additive list options: CLI values are appended to saved values
        merged_packages = tuple(saved.get("packages", [])) + tuple(packages)
        merged_editable = tuple(saved.get("editable", [])) + tuple(editable)
        merged_constraints = tuple(Path(p) for p in saved.get("constraints", [])) + tuple(Path(p) for p in constraints)
        merged_overrides = tuple(Path(p) for p in saved.get("overrides", [])) + tuple(Path(p) for p in overrides)

        # Scalar options: use CLI value only when explicitly provided on the command line
        def _resolve(param_name: str, saved_key: str, default):
            if ctx.get_parameter_source(param_name) == ParameterSource.COMMANDLINE:
                return ctx.params[param_name]
            return saved.get(saved_key, default)

        config = SetupConfig(
            packages=merged_packages,
            editable=tuple(Path(p) for p in merged_editable),
            name=name,
            base=Path(saved.get("base", str(resolved_base))) if base is None else resolved_base,
            constraints=merged_constraints,
            overrides=merged_overrides,
            policy=_resolve("policy", "policy", "latest"),
            no_system_constraints=_resolve("no_system_constraints", "no_system_constraints", False),
            no_system_overrides=_resolve("no_system_overrides", "no_system_overrides", False),
            torch_backend=_resolve("torch_backend", "torch_backend", "cpu"),
            install_kernel=_resolve("install_kernel", "install_kernel", False),
            display_name=_resolve("display_name", "display_name", None),
            dry_run=dry_run,
            verbose=verbose,
        )
    else:
        config = SetupConfig(
            packages=tuple(packages), editable=tuple(editable), name=name,
            base=resolved_base,
            display_name=display_name, constraints=tuple(Path(p) for p in constraints),
            overrides=tuple(Path(p) for p in overrides), policy=policy,
            no_system_constraints=no_system_constraints, no_system_overrides=no_system_overrides,
            torch_backend=torch_backend, install_kernel=install_kernel,
            dry_run=dry_run, verbose=verbose,
        )
    create_environment(config)


def main(argv: Sequence[str] | None = None) -> int:
    """Run the Click CLI, optionally with an argv sequence."""
    cli.main(args=list(argv) if argv is not None else None, standalone_mode=False)
    return 0


if __name__ == "__main__":
    cli()
