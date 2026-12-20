"""Capabilities and operational limits declared by each tested profile."""

from dataclasses import dataclass


@dataclass(frozen=True)
class Capabilities:
    name: str
    store: str
    transport: str
    shared_sql_session: bool
    limits: tuple[str, ...]
