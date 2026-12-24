# SPDX-FileCopyrightText: Queuecumber contributors

"""SQLAlchemy mappings owned by Queuecumber in the business database."""

from datetime import datetime
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB, insert
from sqlalchemy.ext.asyncio import AsyncSession  # noqa: TC002 - Public runtime annotations.
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from ._submission import Submission
from .activity import InputT, T  # noqa: TC001 - Public runtime annotations.
from .workflow import Handler  # noqa: TC001 - Public runtime annotations.


class _OutboxBase(DeclarativeBase):
    pass


class OutboxStart(_OutboxBase):
    """A workflow start request. Query it through the application's session.

    Use Outbox.enqueue() for writes and leave delivery state to the relay.
    """

    __tablename__ = "qc_starts"
    __table_args__ = (
        sa.Index(
            "qc_starts_due",
            "due",
            postgresql_where=sa.text("accepted IS NULL AND NOT review"),
        ),
    )

    namespace: Mapped[str] = mapped_column(sa.Text, primary_key=True)
    tenant: Mapped[str] = mapped_column(sa.Text, primary_key=True)
    workflow: Mapped[str] = mapped_column(sa.Text, primary_key=True)
    request_key: Mapped[str] = mapped_column(sa.Text, primary_key=True)
    request: Mapped[dict[str, Any]] = mapped_column(JSONB)
    created: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True),
        server_default=sa.func.statement_timestamp(),
    )
    deadline: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True),
        server_default=sa.text("statement_timestamp() + interval '24 hours'"),
    )
    due: Mapped[datetime] = mapped_column(
        sa.DateTime(timezone=True),
        server_default=sa.func.statement_timestamp(),
    )
    attempts: Mapped[int] = mapped_column(sa.BigInteger, server_default=sa.text("0"))
    accepted: Mapped[UUID | None]
    review: Mapped[bool] = mapped_column(server_default=sa.false())
    last_error: Mapped[str | None] = mapped_column(sa.Text)


class Outbox(Submission):
    """Submit work through a business transaction without a journal connection."""

    async def enqueue(
        self,
        session: AsyncSession,
        workflow: Handler[InputT, T],
        value: InputT,
        *,
        key: str,
        workflow_id: str | None = None,
    ) -> OutboxStart:
        """Insert an intent, or return the existing one for an identical request."""
        if not key or not session.in_transaction():
            msg = "transaction and request key required"
            raise ValueError(msg)
        request = self.start_request(
            workflow,
            value,
            idempotency_key=key,
            workflow_id=workflow_id,
            request_ttl=172800,
        )
        statement = insert(OutboxStart).values(
            namespace=self.namespace,
            tenant=self.tenant,
            workflow=workflow.name,
            request_key=key,
            request=request,
        )
        # The proposed run ID changes on every attempt. All other fields must match.
        skip = sa.literal("run", type_=sa.Text)
        existing = OutboxStart.request.op("-")(skip)
        proposed = statement.excluded.request.op("-")(skip)
        statement = statement.on_conflict_do_update(
            index_elements=[
                OutboxStart.namespace,
                OutboxStart.tenant,
                OutboxStart.workflow,
                OutboxStart.request_key,
            ],
            set_={"request_key": statement.excluded.request_key},
            where=existing == proposed,
        )
        row = await session.scalar(
            statement.returning(OutboxStart),
            execution_options={"populate_existing": True},
        )
        if row is None:
            msg = "outbox key conflict"
            raise ValueError(msg)
        return row

    async def get(
        self,
        session: AsyncSession,
        workflow: Handler[InputT, T],
        *,
        key: str,
    ) -> OutboxStart | None:
        """Refresh a single delivery record from the business database."""
        self.check("read", workflow.name)
        return await session.get(
            OutboxStart,
            (self.namespace, self.tenant, workflow.name, key),
            populate_existing=True,
        )
