# easi-venv-setup.py User Guide

`easi-venv-setup.py` creates lightweight Python virtual environments for EASI images.

Its design goal is simple:
- reuse what is already available in the EASI base environment
- install only what is missing or needs a newer version
- keep setup fast and predictable for notebooks, scripts, and workers

It uses `uv`, creates a venv with system site-packages visibility, resolves dependencies with a dry run, then installs only the packages that are new or upgraded relative to the base environment.

## Who This Is For

This tool is useful when you:
- work on EASI images that already contain many packages
- want per-project package isolation without duplicating the full environment
- need a repeatable way to create environments from CLI or Python code

This tool is probably not the right fit when you need:
- a fully isolated environment with no visibility into system packages
- full lockfile workflows and strict reproducibility across non-EASI platforms
- non-Python dependency management (apt/conda/system libs)

## How It Works

At a high level, the tool:
1. Finds the base Python (typically `/env/bin/python`).
2. Creates a venv with `--system-site-packages`.
3. Adds a `.pth` file so base site-packages are importable in the venv.
4. Discovers constraint and override files (depending on policy/options).
5. Runs `uv pip install --dry-run` to resolve dependencies.
6. Compares resolved versions to the base freeze.
7. Installs only packages that are new or upgraded (`--no-deps`).
8. Optionally installs editable projects and a Jupyter kernel.

`--no-deps` is intentional here: dependency solving already happened in dry-run, and install is limited to the resolved packages that are truly missing or upgraded.

## Requirements

- Python 3
- `uv` available on `PATH`
- EASI-style base environment (for best results), including:
  - `/env/bin/python` (or equivalent detected interpreter)
  - optional image-provided files such as `/conf/constraints.txt`, `/conf/pip-overrides.txt`, `/conf/no-binary.txt`

## Quick Start

Create a new environment named `myvenv` with a couple of packages:

```bash
python easi-venv-setup.py \
  -p dask \
  -p distributed \
  --name myvenv
```

Activate it:

```bash
source ${HOME}/venvs/myvenv/bin/activate
```

## CLI Usage

```bash
python easi-venv-setup.py [OPTIONS]
```

Core options:
- `-p, --packages TEXT` repeat for each package specifier
- `-e, --editable TEXT` repeat for each editable project path
- `--name TEXT` environment name (default: `myvenv`)
- `--base PATH` base directory for envs (default: `${HOME}/venvs`)
- `--policy [latest|system]` resolution behavior
- `--dry-run` resolve only, do not install
- `--install-kernel` register an IPython kernel
- `--display-name TEXT` kernel display name
- `--verbose` debug logging
- `--update` re-run using the saved config (see [Updating an Environment](#updating-an-environment))

Constraint controls:
- `--constraints PATH` add extra constraint files (repeatable)
- `--overrides PATH` add extra override files (repeatable)
- `--no-system-constraints` ignore discovered image constraints
- `--no-pip-overrides` ignore discovered image overrides

PyTorch control:
- `--torch-backend TEXT` passed through to uv (default: `cpu`)

## Common Usage Patterns

### 1) Typical notebook/project environment

```bash
python easi-venv-setup.py \
  -p pandas \
  -p scikit-learn \
  --name project-a \
  --install-kernel \
  --display-name "Project A"
```

### 2) Keep close to the system image

Use `--policy system` to prioritize exact versions from the base image freeze:

```bash
python easi-venv-setup.py \
  -p dask \
  -p distributed \
  --policy system \
  --name dask-system-aligned
```

### 3) Test resolution before making changes

```bash
python easi-venv-setup.py \
  -p xgboost \
  -p lightgbm \
  --name ml-test \
  --dry-run
```

### 4) Install local code in editable mode

```bash
python easi-venv-setup.py \
  -p pytest \
  -e . \
  --name dev-env
```

### 5) Add custom constraints/overrides

```bash
python easi-venv-setup.py \
  -p geopandas \
  --constraints ./constraints-team.txt \
  --overrides ./overrides-team.txt \
  --name geo-env
```

## Updating an Environment

After a successful install the script writes `easi-venv-info.json` inside the venv directory, recording the image name, timestamps, and the config used.

Use `--update` to re-run with the saved config:

```bash
# Re-run the exact same config (e.g. after an image upgrade)
python easi-venv-setup.py --update --name myvenv

# Re-run and add a new package
python easi-venv-setup.py --update --name myvenv -p scipy
```

Behaviour of `--update`:
- **List options** (`--packages`, `--editable`, `--constraints`, `--overrides`): CLI values are *appended* to the saved list.
- **Scalar options** (`--policy`, `--torch-backend`, flags): CLI value wins only when explicitly provided; otherwise the saved value is used.
- If no info file exists (e.g. venv was created outside this script) a warning is printed and the script proceeds with the CLI options as given.

> **Tip:** `easi-venv-info.json` is plain JSON — you can edit it directly to change the saved packages or policy before running `--update`.

## Using It as a Python API

The module is importable and exposes `SetupConfig` and `create_environment`.

```python
from pathlib import Path
import importlib.util

spec = importlib.util.spec_from_file_location(
    "easi_venv_setup", "easi-venv-setup.py"
)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

cfg = mod.SetupConfig(
    packages=("dask", "distributed"),
    name="worker-env",
    base=Path.home() / "venvs",
    policy="latest",
    dry_run=False,
)

result = mod.create_environment(cfg)
print(result.environment)
print(result.installed)
```

Returned `EnvironmentResult` contains:
- `environment`: target venv path
- `resolved`: resolved package pins from dry-run output
- `installed`: packages actually installed into venv
- `constraints`: effective constraint files used
- `overrides`: effective override files used

## Understanding Policy and Constraints

`latest` (default):
- can include discovered image constraints/overrides unless disabled
- aims to resolve the latest compatible set under active constraints

`system`:
- creates a temporary exact constraint file from the base environment freeze
- strongly biases resolution toward base image versions

Important detail:
- even with `latest`, the tool only installs packages that are missing or newer than system versions
- exact matches to system versions are skipped

## Where Use Cases Extend Beyond Tool Intent

Use this tool for lightweight, EASI-aware overlay environments.

If your use case extends beyond that intent, use another workflow:
- Need strict full reproducibility across machines: use lockfile-based tooling and fully isolated envs.
- Need complete separation from system packages: create envs without `--system-site-packages`.
- Need non-Python/system dependency control: use container/image build pipelines.
- Need broad project lifecycle management (build/test/publish): use dedicated project tooling (`tox`, `nox`, `hatch`, CI pipelines).

## Limitations and Assumptions

- Assumes `uv` exists on `PATH`.
- Best behavior assumes EASI image conventions (`/env`, optional `/conf` files).
- Only explicit package pins (`name==version`) are compared for skip/upgrade logic.
- Editable installs are done with `--no-deps`; dependency management should come from package specs/constraints.

In other words, editable install should add your project code only; dependencies should be declared and installed through normal package specs/constraints. Use a separate setup call to customise your environment first if required.

## Troubleshooting

- `uv was not found on PATH`
  - Install `uv` or add it to `PATH`.

- `At least one package or editable project is required`
  - Pass at least one `-p/--packages` or `-e/--editable`.

- `Constraint file not found or unreadable`
  - Verify every path passed to `--constraints` or `--overrides` exists.

- Dependency resolution failed
  - Re-run with `--verbose` and/or `--dry-run`.
  - Start with fewer packages, then add constraints/overrides incrementally.

- Install fails (after resolution) or a runtime/import shows a missing dependency
  - This is usually an undeclared or optional dependency in an upstream package.
  - Install the missing package in a separate script call, then retry your workflow.
  - Example: `python easi-venv-setup.py --name myvenv -p missing-package`

## Related Files

- `easi-venv-setup.py`: Python CLI and API implementation
- `easi-venv-setup.sh`: shell variant for env-var-driven usage
- `tests/test_easi_venv_setup.py`: focused unit tests for core behaviors
