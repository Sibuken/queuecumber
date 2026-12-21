# SPDX-FileCopyrightText: Queuecumber contributors

"""Select a trusted disposable test lab without loading drivers on the host."""

from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from .profile import Profile


@dataclass(frozen=True)
class Lab:
    """Describe the provider, test controls and Compose dependencies."""

    name: str
    provider: str
    adapter: str
    services: tuple[str, ...]
    version: tuple[str, ...]
    compose_file: str

    def open(self) -> AbstractContextManager[Profile]:
        """Load the selected driver inside the test container."""
        module, klass = self.adapter.split(":")
        return getattr(import_module(module), klass)()


LABS = (
    Lab(
        "postgres",
        "postgresql",
        "tests.backends.postgres:Postgres",
        ("db", "pool"),
        ("db", "postgres", "--version"),
        "compose.yaml",
    ),
)


def selected() -> Lab:
    """Reject missing and ambiguous registrations before starting containers."""
    name = os.getenv("QC_BACKEND_LAB", "postgres")
    matches = [lab for lab in LABS if lab.name == name]
    if len(matches) != 1:
        msg = "Expected one registered QC_BACKEND_LAB"
        raise ValueError(msg)
    return matches[0]


if __name__ == "__main__":
    with selected().open() as profile:
        print(json.dumps([asdict(profile.capabilities)], indent=2))
