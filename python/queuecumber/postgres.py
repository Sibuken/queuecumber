# SPDX-FileCopyrightText: Queuecumber contributors

"""PostgreSQL implementation of the workflow client contract."""

from typing import TYPE_CHECKING, Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession

from queuecumber.codec import encode

if TYPE_CHECKING:
    from queuecumber.backend import RunKey


def _params(key: RunKey) -> dict[str, str]:
    return {"ns": key.namespace, "tenant": key.tenant, "run": key.run_id}


class Postgres:
    """Use a caller-owned async engine. The client never disposes the pool."""

    def __init__(self, engine: AsyncEngine) -> None:
        """Retain the caller-owned engine."""
        self.engine = engine

    async def execute(
        self,
        operation: str,
        request: dict[str, Any],
        *,
        session: object | None = None,
    ) -> Any:  # noqa: ANN401 - PostgreSQL returns command-specific JSON.
        """Apply a journal command in the supplied or a new transaction."""
        statement = text("select queuecumber.apply(:op, cast(:request as jsonb))")
        params = {"op": operation, "request": encode(request).decode()}
        if session is not None:
            if not isinstance(session, AsyncSession):
                msg = "PostgreSQL requires an AsyncSession"
                raise TypeError(msg)
            return (await session.execute(statement, params)).scalar_one()
        async with self.engine.begin() as conn:
            return (await conn.execute(statement, params)).scalar_one()

    async def workflow(self, key: RunKey) -> str:
        """Look up the registered workflow for a scoped run."""
        async with self.engine.connect() as conn:
            return (
                await conn.execute(
                    text("""
                select workflow from queuecumber.runs
                where run_id=:run and namespace=:ns and tenant=:tenant
            """),
                    _params(key),
                )
            ).scalar_one()

    async def result(self, key: RunKey) -> tuple[str, Any]:
        """Read the stored state and serialized result."""
        async with self.engine.connect() as conn:
            status, value = (
                await conn.execute(
                    text("""
                select status, result from queuecumber.runs
                where run_id=:run and namespace=:ns and tenant=:tenant
            """),
                    _params(key),
                )
            ).one()
            return status, value

    async def child_summary(self, key: RunKey) -> dict[str, int]:
        """Count children grouped by their current state."""
        async with self.engine.connect() as conn:
            rows = await conn.execute(
                text("""
                select y.status, count(*) from queuecumber.children c
                join queuecumber.runs y on y.run_id=c.child
                where c.parent=:run and y.namespace=:ns and y.tenant=:tenant
                group by y.status
            """),
                _params(key),
            )
            return dict(rows.all())

    async def failed_children(self, key: RunKey) -> list[str]:
        """List child IDs eligible for a failed-only rerun."""
        async with self.engine.connect() as conn:
            rows = await conn.execute(
                text("""
                select y.run_id from queuecumber.children c
                join queuecumber.runs y on c.child=y.run_id
                where c.parent=:run and y.namespace=:ns and y.tenant=:tenant
                  and y.status in ('FAILED','TIMED_OUT')
            """),
                _params(key),
            )
            return [str(run_id) for run_id in rows.scalars()]
