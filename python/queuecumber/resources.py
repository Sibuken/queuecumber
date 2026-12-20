"""Read packaged data or the same canonical files in a source checkout."""

from importlib.resources import files
from pathlib import Path
from typing import Literal


def resource(folder: Literal["contracts", "migrations", "deploy"], name: str) -> str:
    data = files("queuecumber").joinpath(folder).joinpath(name)
    if data.is_file():
        return data.read_text(encoding="utf-8")
    # Setuptools maps these directories into the wheel during build.
    package = Path(__file__).resolve().parent
    if package.parent.name != "python":
        raise FileNotFoundError(f"Missing package resource {folder}/{name}")
    root = package.parents[1]
    source = root / "spec" if folder == "contracts" else root
    return (source / folder / name).read_text(encoding="utf-8")
