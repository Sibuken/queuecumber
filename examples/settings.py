# SPDX-FileCopyrightText: Queuecumber contributors

"""Configuration for the example applications and disposable benchmark."""

from pydantic import Field, SecretStr

from queuecumber.settings import Settings


class BusinessSettings(Settings):
    """Configure the business database connection."""

    dsn: SecretStr = Field(validation_alias="QUEUECUMBER_OUTBOX_DSN")


class BenchmarkSettings(Settings):
    """Configure the benchmark clients and services."""

    worker_pid: int = Field(gt=0, validation_alias="DEMO_WORKER_PID")
    query_seconds: float = Field(gt=0, validation_alias="PREFECT_WORKER_QUERY_SECONDS")
    prefect_limit: int = Field(default=2, gt=0, validation_alias="BENCH_PREFECT_LIMIT")
    temporal_address: str | None = Field(
        default=None,
        validation_alias="TEMPORAL_ADDRESS",
    )
    temporal_worker_pid: int | None = Field(
        default=None,
        gt=0,
        validation_alias="TEMPORAL_WORKER_PID",
    )
    temporal_max_activities: int = Field(
        default=1,
        gt=0,
        validation_alias="TEMPORAL_MAX_ACTIVITIES",
    )
    allow_loaded: bool = Field(default=False, validation_alias="BENCH_ALLOW_LOADED")
    canary_dir: str | None = Field(default=None, validation_alias="BENCH_CANARY_DIR")


class LabSettings(Settings):
    """Locate the isolated test environment."""

    cloud_url: str = Field("http://127.0.0.1:8000", validation_alias="CLOUD_URL")
    fail_warm: str = Field("no", validation_alias="FAIL_WARM")


class OrderBenchmarkSettings(Settings):
    """Select the active order orchestrators."""

    order_pool_size: int | None = Field(
        default=None,
        ge=0,
        le=8,
        validation_alias="DEMO_ORDER_POOL_SIZE",
    )
    queuecumber_only: bool = Field(
        default=False,
        validation_alias="DEMO_QUEUECUMBER_ONLY",
    )


class CarrierSettings(BusinessSettings):
    """Configure the simulated carrier service."""

    url: str = Field(validation_alias="DEMO_CARRIER_URL")
