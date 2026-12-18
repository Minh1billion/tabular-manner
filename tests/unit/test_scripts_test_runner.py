import importlib.util
from pathlib import Path

import pytest

_SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "test.py"
_spec = importlib.util.spec_from_file_location("scripts_test_runner", _SCRIPT)
runner = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(runner)


@pytest.mark.test_id("UT-469")
def test_defaults_to_whole_suite():
    assert runner.build_pytest_args([]) == ["tests"]


@pytest.mark.test_id("UT-470")
def test_target_flags_select_directories():
    cmd = runner.build_pytest_args(["--unit", "--integration"])
    assert cmd == ["tests/unit", "tests/integration"]


@pytest.mark.test_id("UT-471")
@pytest.mark.parametrize(
    "args",
    [
        ["-x", "-q"],
        ["-k", "operator and not slow"],
        ["--maxfail=2", "--tb=short"],
        ["-m", "unit", "-rA"],
        ["tests/unit/domain"],
        ["tests/unit/domain/test_x.py::test_case"],
    ],
)
def test_safe_arguments_are_forwarded(args):
    cmd = runner.build_pytest_args(args)
    assert cmd[-len(args):] == args


@pytest.mark.test_id("UT-472")
@pytest.mark.parametrize(
    "args",
    [
        ["-p", "evil_plugin"],
        ["-pevil_plugin"],
        ["-c", "other.ini"],
        ["-o", "addopts=--x"],
        ["--rootdir=/tmp"],
        ["--pyargs", "os"],
        ["../outside"],
        ["/etc/passwd"],
        ["-k"],
    ],
)
def test_unsafe_arguments_are_rejected(args):
    with pytest.raises(ValueError):
        runner.build_pytest_args(args)
