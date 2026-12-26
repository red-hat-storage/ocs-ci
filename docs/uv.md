# UV Usage

## Overview
We now have the ability to manage the project dependencies and execution with [uv](https://docs.astral.sh/uv/).

## Required uv version
This repository pins the supported uv range in `pyproject.toml` (`[tool.uv] required-version`).
Use **uv >=0.13.8** so installs match the committed `uv.lock` format (`revision = 5`).

Check your version:

```
uv --version
```

If you are below that version, upgrade before running `uv sync` / `uv lock`.

## Basic Usage
For more detailed information about uv, please refer to their own [documentation](https://docs.astral.sh/uv/).

### Project Setup
#### Python Versions
If needed, uv can be used to install different versions of python on your system: [Installing Python](https://docs.astral.sh/uv/guides/install-python/). Otherwise it will detect and use the versions installed on your system already.

#### Project Dependencies
You can sync the project dependencies by running `uv sync` from the project directory. This will create a venv in `<PROJECT_DIR>/.venv` based on the dependencies defined in the `pyproject.toml`.
> [!WARNING]
> If you already have a venv at `<PROJECT_DIR>/.venv` you will want to move or remove it before running `uv sync`
```
uv sync --locked
```

### Executing Entry-points
All of our existing project entry points are accessible through `uv run`. All of the same CLI parameters exist here as the code entry points are the same. The main difference is that uv will ensure we are running these with our projects virtual environment, and that all of our dependencies are installed.

Examples:
```
uv run run-ci --help
uv run deploy-fusion --help
uv run vsphere-cleanup --help
```

### Managing Dependencies
Now that uv is handling the project dependencies, when adding or updating dependencies we will want to do so through uv. This is to ensure that our files get updated properly, as well as ensure we are using compatible versions.

For in depth information on adding, removing, or updating dependencies, please refer to the uv [dependency documentation](https://docs.astral.sh/uv/concepts/projects/dependencies/)

### Git dependencies (`ocp-network-split`)

`ocp-network-split` is installed from `requirements.txt` as a **non-editable** git URL:

```
git+https://github.com/red-hat-storage/ocp-network-split.git#egg=ocp-network-split
```

uv rejects `-e git+...` (editable installs are for local paths only). pip accepts the non-editable form as well, so this line works for both. The local ocs-ci package stays editable via `-e .` on the next line.

Do **not** add `src/ocp-network-split` (or similar) as a git submodule / gitlink unless you also commit a matching `.gitmodules` entry. An orphan mode-`160000` gitlink with no `.gitmodules` makes `actions/checkout` fail its post-checkout step (`git` exit 128) on every PR Checks run.

To detect an orphan gitlink:

```
git ls-files -s src/ocp-network-split
```

A `160000` mode with no `.gitmodules` means remove it:

```
git rm src/ocp-network-split
```
