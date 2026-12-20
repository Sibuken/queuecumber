"""Configuration for the example applications and disposable benchmark."""

from pydantic import Field, SecretStr

from queuecumber.settings import Settings


class BusinessSettings(Settings):
    dsn: SecretStr = Field(validation_alias="QUEUECUMBER_OUTBOX_DSN")


class BenchmarkSettings(Settings):
    worker_pid: int = Field(gt=0, validation_alias="DEMO_WORKER_PID")
    query_seconds: float = Field(gt=0, validation_alias="PREFECT_WORKER_QUERY_SECONDS")


class LabSettings(Settings):
    cloud_url: str = Field("http://127.0.0.1:8000", validation_alias="CLOUD_URL")
    fail_warm: str = Field("no", validation_alias="FAIL_WARM")
