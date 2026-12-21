# SPDX-FileCopyrightText: Queuecumber contributors

"""Read only the environment required by each process. No implicit dotenv files."""

from functools import cache

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Read process settings from the environment."""

    model_config = SettingsConfigDict(
        case_sensitive=True,
        frozen=True,
        hide_input_in_errors=True,
    )


class ApplicationSettings(Settings):
    """Select the application registry and build."""

    app: str = Field("snapshot", validation_alias="QUEUECUMBER_APP")
    build: str = Field("001", validation_alias="QUEUECUMBER_BUILD")


class JournalSettings(Settings):
    """Connect to the PostgreSQL journal."""

    dsn: SecretStr = Field(validation_alias="QUEUECUMBER_DSN")


@cache
def cluster_dsn(name: str) -> SecretStr:
    """Resolve the variable named by the trusted cluster configuration."""

    class ClusterSettings(Settings):
        dsn: SecretStr = Field(validation_alias=name)

    return ClusterSettings().dsn


# These settings are immutable for the lifetime of a worker or management process.
application_settings = cache(ApplicationSettings)
