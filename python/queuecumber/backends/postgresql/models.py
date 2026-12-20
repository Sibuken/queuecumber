# SPDX-FileCopyrightText: Queuecumber contributors

"""SQLAlchemy mappings owned by Queuecumber in the business database."""

from datetime import datetime
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class _OutboxBase(DeclarativeBase):
    pass


class OutboxStart(_OutboxBase):
    """A workflow start request. Query it through the application's session.

    Use enqueue() for writes and leave delivery state to the relay.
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
