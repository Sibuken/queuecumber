# SPDX-FileCopyrightText: Queuecumber contributors

"""Read only the environment required by each process. No implicit dotenv files."""

import os
from dataclasses import dataclass, field
from functools import cache


class SettingsError(ValueError):
    """Report a missing or invalid environment setting without leaking secrets."""


class SecretStr:
    """Wrap a sensitive string so repr() and str() never expose its value."""

    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        """Store the underlying secret value."""
        self._value = value

    def get_secret_value(self) -> str:
        """Return the underlying secret string."""
        return self._value

    def __repr__(self) -> str:
        """Hide the secret value in debug representations."""
        return "SecretStr('**********')"

    def __str__(self) -> str:
        """Hide the secret value in string formatting."""
        return "**********"

    def __eq__(self, other: object) -> bool:
        """Compare secret values only against other SecretStr instances."""
        if not isinstance(other, SecretStr):
            return NotImplemented
        return self._value == other._value

    def __hash__(self) -> int:
        """Hash the underlying secret value."""
        return hash(self._value)


def _require_env(name: str) -> str:
    value = os.environ.get(name)
    if not value:
        msg = f"missing required setting {name}"
        raise SettingsError(msg)
    return value


@dataclass(frozen=True)
class ApplicationSettings:
    """Select the application registry and build."""

    app: str = field(
        default_factory=lambda: os.environ.get("QUEUECUMBER_APP", "snapshot"),
    )
    build: str = field(
        default_factory=lambda: os.environ.get("QUEUECUMBER_BUILD", "001"),
    )


@dataclass(frozen=True)
class JournalSettings:
    """Connect to the PostgreSQL journal."""

    dsn: SecretStr = field(
        default_factory=lambda: SecretStr(_require_env("QUEUECUMBER_DSN")),
    )


@cache
def cluster_dsn(name: str) -> SecretStr:
    """Resolve the variable named by the trusted cluster configuration."""
    return SecretStr(_require_env(name))


# These settings are immutable for the lifetime of a worker or management process.
application_settings = cache(ApplicationSettings)
