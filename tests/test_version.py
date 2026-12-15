import tomllib
from pathlib import Path

import reliable_outbox


def test_dunder_version_matches_the_package_metadata() -> None:
    pyproject = Path(__file__).resolve().parent.parent / "pyproject.toml"
    declared = tomllib.loads(pyproject.read_text())["project"]["version"]
    assert reliable_outbox.__version__ == declared
