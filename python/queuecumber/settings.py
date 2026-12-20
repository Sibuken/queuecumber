"""Read only the environment required by each process. No implicit dotenv files."""

from functools import cache
from pathlib import Path

from pydantic import BaseModel, Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        case_sensitive=True, frozen=True, hide_input_in_errors=True
    )


class ApplicationSettings(Settings):
    app: str = Field("snapshot", validation_alias="QUEUECUMBER_APP")
    build: str = Field("001", validation_alias="QUEUECUMBER_BUILD")


class ClientSettings(Settings):
    api: str = Field("http://127.0.0.1:8170", validation_alias="QUEUECUMBER_API")
    origin: str | None = Field(None, validation_alias="QUEUECUMBER_ORIGIN")


class JournalSettings(Settings):
    dsn: SecretStr = Field(validation_alias="QUEUECUMBER_DSN")


class ListenerSettings(Settings):
    listen_dsn: SecretStr = Field(validation_alias="QUEUECUMBER_LISTEN_DSN")


class OutboxSettings(Settings):
    outbox_dsn: SecretStr | None = Field(
        None, validation_alias="QUEUECUMBER_OUTBOX_DSN"
    )
    dsn: SecretStr | None = Field(None, validation_alias="QUEUECUMBER_DSN")


class ComposeSettings(Settings):
    build: str = Field(validation_alias="QC_BUILD")
    compose_file: Path | None = Field(None, validation_alias="COMPOSE_FILE")


class WatcherSettings(ComposeSettings):
    dsn: SecretStr = Field(validation_alias="WATCH_DSN")


class Cluster(BaseModel):
    dsn_env: str = Field(min_length=1)
    permissions: list[str]


class ManagementSettings(Settings):
    clusters: dict[str, Cluster] = Field(
        default_factory=dict, validation_alias="QUEUECUMBER_CLUSTERS"
    )
    origin: str = Field("http://127.0.0.1:8170", validation_alias="QUEUECUMBER_ORIGIN")
    proxy_secret: SecretStr | None = Field(
        None, validation_alias="QUEUECUMBER_PROXY_SECRET"
    )
    trace_url: str = Field("", validation_alias="QUEUECUMBER_TRACE_URL")
    logs_url: str = Field("", validation_alias="QUEUECUMBER_LOGS_URL")


class IdentitySettings(Settings):
    dsn: SecretStr = Field(validation_alias="QC_AUTH")


class NotificationSettings(Settings):
    webhooks: dict[str, dict[str, SecretStr]] = Field(
        validation_alias="QUEUECUMBER_WEBHOOKS"
    )


class TelemetrySettings(Settings):
    endpoint: str = Field(
        "", validation_alias="OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", repr=False
    )


@cache
def cluster_dsn(name: str) -> SecretStr:
    """Resolve the variable named by the trusted cluster configuration."""

    class ClusterSettings(Settings):
        dsn: SecretStr = Field(validation_alias=name)

    return ClusterSettings().dsn


# These settings are immutable for the lifetime of a worker or management process.
application_settings = cache(ApplicationSettings)
management_settings = cache(ManagementSettings)
identity_settings = cache(IdentitySettings)
telemetry_settings = cache(TelemetrySettings)
