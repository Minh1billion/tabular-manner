import runpy
import shutil
import sys
from pathlib import Path


def _find_repo_root(marker: str = "pyproject.toml") -> Path:
    """Walk up from the current working directory to find the repo root.

    `tm` is a development helper that runs the scripts under `scripts/` of a
    cloned `tabular-manner` checkout. Those scripts are NOT shipped in the
    published package, so the root is resolved from the cwd (where `tm` is
    invoked) and must contain both `pyproject.toml` and a `scripts/` directory.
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
    for cache_dir in root.rglob("__pycache__"):
        shutil.rmtree(cache_dir, ignore_errors=True)


def _available_scripts(scripts_dir: Path) -> list[str]:
    return sorted(path.stem for path in scripts_dir.glob("*.py"))


def run_script(name: str, args: list[str]) -> None:
    """Run `scripts/<name>.py` with `args` as sys.argv, accepting the name with or without a `.py` suffix."""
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

    sys.argv = [str(script_path), *args]
    try:
        runpy.run_path(str(script_path), run_name="__main__")
    finally:
        _clean_pycache(project_root)


def main() -> None:
    """Entry point for the `tm` console script: `tm <script>[.py] [args...]`."""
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
