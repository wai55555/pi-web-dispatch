"""Version single-sourcing: `__version__` is the source, `--version` prints it,
and `pyproject.toml` resolves the version dynamically instead of hardcoding it.

These tests do not touch the network or pi-web; they only exercise argument
parsing and packaging metadata.
"""
import sys
import tomllib
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from pi_web_dispatch import __version__, cli

ROOT = Path(__file__).resolve().parent.parent


def test_version_flag_matches_dunder_version(capsys):
    try:
        cli.main(["--version"])
    except SystemExit as exc:          # argparse exits after printing
        assert exc.code == 0
    out = capsys.readouterr().out.strip()
    assert out == f"pi-web-dispatch {__version__}"
    assert out == "pi-web-dispatch 0.1.0"


def test_pyproject_has_no_static_version():
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    project = data["project"]

    assert "version" not in project, "pyproject must not hardcode a version"
    assert project["dynamic"] == ["version"]

    attr = data["tool"]["setuptools"]["dynamic"]["version"]["attr"]
    assert attr == "pi_web_dispatch.__version__"
