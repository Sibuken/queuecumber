"""Read packaged data or the same canonical files in a source checkout."""

from importlib.resources import files
from pathlib import Path
from typing import Literal


def resource(folder: Literal["contracts"], name: str) -> str:
    data = files("queuecumber").joinpath(folder).joinpath(name)
    if data.is_file():
        return data.read_text(encoding="utf-8")
    # Only the OpenAPI contract lives outside the Python package in a checkout.
    package = Path(__file__).resolve().parent
    if folder != "contracts" or package.parent.name != "python":
        raise FileNotFoundError(f"Missing package resource {folder}/{name}")
    root = package.parents[1]
    return (root / folder / name).read_text(encoding="utf-8")
