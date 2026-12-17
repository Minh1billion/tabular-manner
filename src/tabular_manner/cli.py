"""Development helper `tm` that runs the scripts of a cloned tabular-manner checkout."""

import runpy
import shutil
import sys
from pathlib import Path


def _find_repo_root(marker: str = "pyproject.toml") -> Path:
    """Locate the checkout that contains both the marker file and a `scripts/` folder.

    Args:
        marker (str): file name that marks the repo root

    Returns:
        Path: repo root found by walking up from the current working directory.
    """
    for p in [Path.cwd(), *Path.cwd().resolve().parents]:
        if (p / marker).exists() and (p / "scripts").is_dir():
            return p
    raise FileNotFoundError(
        f"Could not find a tabular-manner checkout above {Path.cwd()}. "
        "`tm` is a development helper: clone https://github.com/Minh1billion/tabular-manner "
        "and run it from inside the repo."
    )


def _clean_pycache(root: Path) -> None:
    """Delete every `__pycache__` folder under the repo.

    Args:
        root (Path): repo root to clean

    Returns:
        None: nothing; caches are removed as a side effect.
    """
    for cache_dir in root.rglob("__pycache__"):
        shutil.rmtree(cache_dir, ignore_errors=True)


def _available_scripts(scripts_dir: Path) -> list[str]:
    """List the scripts that `tm` can run.

    Args:
        scripts_dir (Path): folder holding the script files

    Returns:
        list[str]: sorted script names without the `.py` suffix.
    """
    return sorted(path.stem for path in scripts_dir.glob("*.py"))


def run_script(name: str, args: list[str]) -> None:
    """Run one script from `scripts/` as if it was started from the command line.

    Args:
        name (str): script name, with or without `.py`
        args (list[str]): extra arguments passed to the script

    Returns:
        None: nothing; exits with status 1 if the script does not exist.
    """
    project_root = _find_repo_root()
    scripts_dir = project_root / "scripts"
    stem = name[:-3] if name.endswith(".py") else name
    script_path = scripts_dir / f"{stem}.py"

    if not script_path.is_file():
        print(f"Script not found: {script_path}", file=sys.stderr)
        available = _available_scripts(scripts_dir)
        if available:
            print(f"Available scripts: {', '.join(available)}", file=sys.stderr)
        sys.exit(1)

    # Scripts read sys.argv, so it is replaced to mimic running them directly.
    sys.argv = [str(script_path), *args]
    try:
        runpy.run_path(str(script_path), run_name="__main__")
    finally:
        # Runs in `finally` so caches are removed even when the script fails.
        _clean_pycache(project_root)


def main() -> None:
    """Entry point of the `tm` command.

    Returns:
        None: nothing; exits with status 1 on a usage or lookup error.
    """
    argv = sys.argv[1:]
    try:
        scripts_dir = _find_repo_root() / "scripts"
    except FileNotFoundError as exc:
        print(exc, file=sys.stderr)
        sys.exit(1)

    if not argv:
        print("Usage: tm <script>[.py] [args...]", file=sys.stderr)
        available = _available_scripts(scripts_dir)
        if available:
            print(f"Available scripts: {', '.join(available)}", file=sys.stderr)
        sys.exit(1)

    run_script(argv[0], argv[1:])


if __name__ == "__main__":
    main()
