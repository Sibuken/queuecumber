# SPDX-FileCopyrightText: Queuecumber contributors

"""Capabilities and operational limits declared by each tested profile."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Capabilities:
    """Describe the guarantees exercised by one backend profile."""

    name: str
    store: str
    transport: str
    shared_sql_session: bool
    limits: tuple[str, ...]
    subscription_starts: bool = False
