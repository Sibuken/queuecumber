# SPDX-FileCopyrightText: Queuecumber contributors

"""Configuration for the example applications and disposable benchmark."""

import os
from dataclasses import dataclass, field

from queuecumber.settings import SecretStr, SettingsError

_MAX_ORDER_POOL_SIZE = 8
_TRUE_VALUES = frozenset({"1", "true", "yes", "on"})
_FALSE_VALUES = frozenset({"0", "false", "no", "off"})


def _env_str(name: str, default: str | None = None) -> str:
    value = os.environ.get(name)
    if value is None:
        if default is None:
            msg = f"missing required setting {name}"
            raise SettingsError(msg)
        return default
    return value


def _env_opt_str(name: str) -> str | None:
    return os.environ.get(name)


def _env_secret(name: str) -> SecretStr:
    value = os.environ.get(name)
    if not value:
        msg = f"missing required setting {name}"
        raise SettingsError(msg)
    return SecretStr(value)


def _env_pos_int(name: str, default: int | None = None) -> int:
    raw = os.environ.get(name)
    if raw is None:
        if default is None:
            msg = f"missing required setting {name}"
            raise SettingsError(msg)
        return default
    try:
        parsed = int(raw)
    except ValueError as exc:
        msg = f"invalid integer for {name}"
        raise SettingsError(msg) from exc
    if parsed <= 0:
        msg = f"{name} must be greater than 0"
        raise SettingsError(msg)
    return parsed


def _env_opt_pos_int(name: str) -> int | None:
    if name not in os.environ:
        return None
    return _env_pos_int(name)


def _env_pos_float(name: str) -> float:
    raw = _env_str(name)
    try:
        parsed = float(raw)
    except ValueError as exc:
        msg = f"invalid float for {name}"
        raise SettingsError(msg) from exc
    if parsed <= 0:
        msg = f"{name} must be greater than 0"
        raise SettingsError(msg)
    return parsed


def _env_bool(name: str, *, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    lowered = raw.strip().lower()
    if lowered in _TRUE_VALUES:
        return True
    if lowered in _FALSE_VALUES:
        return False
    msg = f"invalid boolean for {name}"
    raise SettingsError(msg)


@dataclass(frozen=True)
class BusinessSettings:
    """Configure the business database connection."""

    dsn: SecretStr = field(
        default_factory=lambda: _env_secret("QUEUECUMBER_OUTBOX_DSN"),
    )


@dataclass(frozen=True)
class BenchmarkSettings:
    """Configure the benchmark clients and services."""

    worker_pid: int = field(default_factory=lambda: _env_pos_int("DEMO_WORKER_PID"))
    query_seconds: float = field(
        default_factory=lambda: _env_pos_float("PREFECT_WORKER_QUERY_SECONDS"),
    )
    prefect_limit: int = field(
        default_factory=lambda: _env_pos_int("BENCH_PREFECT_LIMIT", default=2),
    )
    temporal_address: str | None = field(
        default_factory=lambda: _env_opt_str("TEMPORAL_ADDRESS"),
    )
    temporal_worker_pid: int | None = field(
        default_factory=lambda: _env_opt_pos_int("TEMPORAL_WORKER_PID"),
    )
    temporal_max_activities: int = field(
        default_factory=lambda: _env_pos_int("TEMPORAL_MAX_ACTIVITIES", default=1),
    )
    allow_loaded: bool = field(
        default_factory=lambda: _env_bool("BENCH_ALLOW_LOADED", default=False),
    )
    canary_dir: str | None = field(
        default_factory=lambda: _env_opt_str("BENCH_CANARY_DIR"),
    )


@dataclass(frozen=True)
class LabSettings:
    """Locate the isolated test environment."""

    cloud_url: str = field(
        default_factory=lambda: _env_str("CLOUD_URL", "http://127.0.0.1:8000"),
    )
    fail_warm: str = field(default_factory=lambda: _env_str("FAIL_WARM", "no"))


def _order_pool_size() -> int | None:
    raw = os.environ.get("DEMO_ORDER_POOL_SIZE")
    if raw is None:
        return None
    try:
        size = int(raw)
    except ValueError as exc:
        msg = "invalid integer for DEMO_ORDER_POOL_SIZE"
        raise SettingsError(msg) from exc
    if not 0 <= size <= _MAX_ORDER_POOL_SIZE:
        msg = "DEMO_ORDER_POOL_SIZE must be between 0 and 8"
        raise SettingsError(msg)
    return size


@dataclass(frozen=True)
class OrderBenchmarkSettings:
    """Select the active order orchestrators."""

    order_pool_size: int | None = field(default_factory=_order_pool_size)
    procrastinate_only: bool = field(
        default_factory=lambda: _env_bool("DEMO_PROCRASTINATE_ONLY", default=False),
    )
    queuecumber_only: bool = field(
        default_factory=lambda: _env_bool("DEMO_QUEUECUMBER_ONLY", default=False),
    )


@dataclass(frozen=True)
class CarrierSettings(BusinessSettings):
    """Configure the simulated carrier service."""

    url: str = field(default_factory=lambda: _env_str("DEMO_CARRIER_URL"))
