import os
import sys
from pathlib import Path

import pytest


def _find_repo_root(marker: str = "pyproject.toml") -> Path:
    for p in Path(__file__).resolve().parents:
        if (p / marker).exists():
            return p
    raise FileNotFoundError(marker)


project_root = _find_repo_root()

_TARGET_FLAGS = {
    "--unit": "tests/unit",
    "--integration": "tests/integration",
}


# Only these pytest options are forwarded. Anything else (for example `-p`, `-c`, `-o`, `--rootdir`) can load
# arbitrary code or change the configuration, so it is rejected instead of being passed through.
_SAFE_FLAGS = frozenset(
    {
        "-x", "-q", "-qq", "-v", "-vv", "-vvv", "-s", "-l",
        "--lf", "--ff", "--nf", "--sw", "--co", "--collect-only",
        "--no-header", "--disable-warnings",
    }
)
_SAFE_VALUE_OPTIONS = frozenset({"-k", "-m", "--maxfail", "--tb", "--durations"})
_SAFE_PREFIXES = ("--maxfail=", "--tb=", "--durations=", "-r")


def _is_inside_project(target: str) -> bool:
    """Check that a pytest path or node id (``path::test``) stays inside the repository."""
    path = (project_root / target.split("::", 1)[0]).resolve()
    return path == project_root or project_root in path.parents


def _validate_passthrough(args: list[str]) -> list[str]:
    """Return ``args`` unchanged if every item is a known-safe option, value or in-repo path.

    Raises:
        ValueError: If an option is not on the allow-list or a path points outside the repository.
    """
    checked: list[str] = []
    expecting_value = False
    for arg in args:
        if expecting_value:
            expecting_value = False
        elif arg in _SAFE_VALUE_OPTIONS:
            expecting_value = True
        elif arg in _SAFE_FLAGS or arg.startswith(_SAFE_PREFIXES):
            pass
        elif arg.startswith("-"):
            raise ValueError(f"Unsupported option: {arg}")
        elif not _is_inside_project(arg):
            raise ValueError(f"Path outside the repository: {arg}")
        checked.append(arg)
    if expecting_value:
        raise ValueError(f"Option {checked[-1]} needs a value")
    return checked


def build_pytest_args(args: list[str]) -> list[str]:
    targets = [_TARGET_FLAGS[flag] for flag in args if flag in _TARGET_FLAGS]
    passthrough = _validate_passthrough([arg for arg in args if arg not in _TARGET_FLAGS])

    if not targets:
        targets = ["tests"]

    return [*targets, *passthrough]


def main() -> int:
    try:
        pytest_args = build_pytest_args(sys.argv[1:])
    except ValueError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    print(f"$ pytest {' '.join(pytest_args)}")
    # Run pytest in this process instead of spawning a subprocess, so no command line is ever built from arguments.
    os.chdir(project_root)
    return int(pytest.main(pytest_args))


if __name__ == "__main__":
    sys.exit(main())
