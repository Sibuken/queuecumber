# SPDX-FileCopyrightText: Queuecumber contributors

"""Test-only controls that let every backend run the same failure scenarios."""

from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from contextlib import AbstractContextManager

    from .capabilities import Capabilities


class Profile(Protocol):
    """Drive a disposable journal without exposing its storage implementation."""

    capabilities: Capabilities

    def start(self, workflow: str, key: str | None = None) -> str:
        """Submit a run with an optional stable key."""

    def claim(self, pool: str = "workflow") -> dict:
        """Claim work in the selected pool."""

    def finish(self, job: dict, **out: object) -> str:
        """Commit a result or return the rejection code."""

    def renew(self, job: dict) -> bool:
        """Try to renew a lease."""

    def expire(self, job: dict) -> None:
        """Force the lease to expire."""

    def tick(self) -> None:
        """Run one scheduler pass."""

    def fire_timer(self, run: str) -> None:
        """Make a timer due."""

    def events(self, run: str) -> list:
        """Return event names in journal order."""

    def status(self, run: str) -> str:
        """Return the current workflow state."""

    def ready(self, run: str) -> int:
        """Count runnable commands."""

    def attempts(self, run: str) -> int:
        """Count attempts."""

    def resolve(self, run: str, decision: object) -> object:
        """Supply a decision for an uncertain external write."""

    def worker(self) -> AbstractContextManager:
        """Run a real worker within this context."""

    def wait_completed(self, run: str) -> None:
        """Wait for a successful outcome with a deadline."""

    def notify_twice(self, run: str) -> None:
        """Repeat a wakeup for the same work."""

    async def transactional_start(self, *, commit: bool) -> bool:
        """Check visibility after commit or rollback, or reject unsupported sessions."""

    def acquire_reader(self, source: str) -> dict:
        """Return an opaque lease on the profile's echo subscription."""

    def release_reader(self, lease: dict) -> None:
        """Fence the reader before another can take ownership."""

    def deliver(self, lease: dict, event: dict) -> dict | int | str:
        """Commit a projected action and report its durable outcome."""
