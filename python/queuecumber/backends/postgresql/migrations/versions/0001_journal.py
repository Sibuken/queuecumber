# SPDX-FileCopyrightText: Queuecumber contributors

"""Baseline PostgreSQL journal, compatible with Queuecumber 0.1.0."""

from importlib.resources import files

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001_journal"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Upgrade the PostgreSQL journal to the packaged revision."""
    bind = op.get_bind()
    if sa.inspect(bind).has_table("schema_version", schema="queuecumber"):
        _validate_legacy(bind)
        return
    op.execute(sa.schema.CreateSequence(sa.Sequence("lock_order")))
    _tables()
    op.execute(
        sa.table("schema_version", sa.column("version", sa.Integer()))
        .insert()
        .values(version=1),
    )
    op.execute(
        sa.table(
            "deployments",
            sa.column("namespace", sa.Text()),
            sa.column("worker_group", sa.Text()),
            sa.column("build", sa.Text()),
            sa.column("generation", sa.BigInteger()),
        )
        .insert()
        .values(namespace="cloud", worker_group="cloud", build="001", generation=1),
    )
    op.execute(sa.table("retention").insert().values())
    _routines()


def downgrade() -> None:
    """Reject destructive downgrades of durable history."""
    msg = "The journal contains durable history. Restore a backup to roll back."
    raise RuntimeError(msg)


def _validate_legacy(bind: sa.Connection) -> None:
    """Only adopt a complete pre-Alembic installation of the released schema."""
    inspector = sa.inspect(bind)
    expected = (
        "activations",
        "catalog",
        "cluster_pages",
        "cluster_sync",
        "deployments",
        "destinations",
        "grants",
        "login_codes",
        "management_audit",
        "outbox",
        "page_tokens",
        "quotas",
        "rate_policies",
        "request_keys",
        "retention",
        "schedule_catalog",
        "schedules",
        "schema_version",
        "sessions",
        "turns",
        "watchers",
        "worker_sessions",
        "buckets",
        "receipts",
        "runs",
        "children",
        "graph_nodes",
        "manual_operations",
        "rerun_positions",
        "reruns",
        "reservations",
        "schedule_slots",
        "signals",
        "steps",
        "audit",
        "commands",
        "compensations",
        "timers",
        "attempts",
        "conflicts",
        "history",
        "log_buffers",
        "permit_requests",
        "permits",
    )
    missing = set(expected) - set(inspector.get_table_names(schema="queuecumber"))
    if missing:
        msg = f"Incomplete 0.1.0 journal, missing tables {sorted(missing)}"
        raise ValueError(msg)
    if not bind.exec_driver_sql("""
        select to_regprocedure('queuecumber.apply(text,jsonb)') is not null
           and to_regprocedure('queuecumber.wake_demand(text,text)') is not null
           and to_regclass('queuecumber.lock_order') is not null
    """).scalar_one():
        msg = "Incomplete 0.1.0 journal routines"
        raise ValueError(msg)


def _tables() -> None:
    op.create_table(
        "activations",
        sa.Column("worker_group", sa.TEXT(), nullable=False),
        sa.Column("request_key", sa.TEXT(), nullable=False),
        sa.Column("request", postgresql.JSONB(), nullable=False),
        sa.Column("generation", sa.BIGINT(), nullable=False),
        sa.PrimaryKeyConstraint("worker_group", "request_key", name="activations_pkey"),
    )
    op.create_table(
        "catalog",
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.Column("definition", postgresql.JSONB(), nullable=False),
        sa.Column("registration_id", sa.TEXT(), nullable=False),
        sa.PrimaryKeyConstraint("name", name="catalog_pkey"),
        sa.UniqueConstraint(
            "registration_id",
            name="catalog_registration_id_key",
            postgresql_nulls_not_distinct=False,
        ),
    )
    op.create_table(
        "cluster_pages",
        sa.Column("subject", sa.TEXT(), nullable=False),
        sa.Column("cluster", sa.TEXT(), nullable=False),
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("tenant", sa.TEXT(), nullable=False),
        sa.Column("last_sync", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("items", postgresql.JSONB(), nullable=False),
        sa.PrimaryKeyConstraint(
            "subject",
            "cluster",
            "namespace",
            "tenant",
            name="cluster_pages_pkey",
        ),
    )
    op.create_table(
        "cluster_sync",
        sa.Column("cluster", sa.TEXT(), nullable=False),
        sa.Column("last_sync", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("cluster", name="cluster_sync_pkey"),
    )
    op.create_table(
        "deployments",
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("worker_group", sa.TEXT(), nullable=False),
        sa.Column("build", sa.TEXT(), nullable=False),
        sa.Column("generation", sa.BIGINT()),
        sa.CheckConstraint("generation > 0", name="deployments_generation_check"),
        sa.PrimaryKeyConstraint("namespace", "worker_group", name="deployments_pkey"),
    )
    op.create_table(
        "destinations",
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("tenant", sa.TEXT(), nullable=False),
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.PrimaryKeyConstraint(
            "namespace",
            "tenant",
            "name",
            name="destinations_pkey",
        ),
    )
    op.create_table(
        "grants",
        sa.Column("subject", sa.TEXT(), nullable=False),
        sa.Column("cluster", sa.TEXT(), nullable=False),
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("tenant", sa.TEXT(), nullable=False),
        sa.Column("permissions", postgresql.ARRAY(sa.TEXT()), nullable=False),
        sa.Column("workflows", postgresql.ARRAY(sa.TEXT()), nullable=False),
        sa.PrimaryKeyConstraint(
            "subject",
            "cluster",
            "namespace",
            "tenant",
            name="grants_pkey",
        ),
    )
    op.create_table(
        "login_codes",
        sa.Column("digest", postgresql.BYTEA(), nullable=False),
        sa.Column("subject", sa.TEXT(), nullable=False),
        sa.Column(
            "expires_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("(now() + '00:01:00'::interval)"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("digest", name="login_codes_pkey"),
    )
    op.create_table(
        "management_audit",
        sa.Column("command_id", sa.UUID(), nullable=False),
        sa.Column("cluster", sa.TEXT()),
        sa.Column("namespace", sa.TEXT()),
        sa.Column("tenant", sa.TEXT()),
        sa.Column("target", sa.TEXT()),
        sa.Column("action", sa.TEXT()),
        sa.Column("subject", sa.TEXT()),
        sa.Column("reason", sa.TEXT()),
        sa.Column(
            "at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column("outcome", sa.TEXT()),
        sa.PrimaryKeyConstraint("command_id", name="management_audit_pkey"),
    )
    op.create_table(
        "outbox",
        sa.Column(
            "event_id",
            sa.UUID(),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("namespace", sa.TEXT()),
        sa.Column("tenant", sa.TEXT()),
        sa.Column("destination", sa.TEXT()),
        sa.Column("kind", sa.TEXT()),
        sa.Column("total", sa.INTEGER(), server_default=sa.text("1"), nullable=False),
        sa.Column(
            "created_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column(
            "due",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("(clock_timestamp() + '00:00:00.25'::interval)"),
        ),
        sa.Column("state", sa.TEXT(), server_default=sa.text("'pending'::text")),
        sa.Column("attempts", sa.INTEGER(), server_default=sa.text("0")),
        sa.PrimaryKeyConstraint("event_id", name="outbox_pkey"),
    )
    op.create_index(
        "grouping",
        "outbox",
        ["namespace", "tenant", "destination", "kind"],
        unique=True,
        postgresql_where="((state = 'pending'::text) AND (attempts = 0))",
    )
    op.create_table(
        "page_tokens",
        sa.Column(
            "token",
            sa.UUID(),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("scope", postgresql.JSONB()),
        sa.Column("position", postgresql.JSONB()),
        sa.Column(
            "expires_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("(now() + '00:10:00'::interval)"),
        ),
        sa.PrimaryKeyConstraint("token", name="page_tokens_pkey"),
    )
    op.create_index("token_expiry", "page_tokens", ["expires_at"], unique=False)
    op.create_table(
        "quotas",
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.Column("key", sa.TEXT(), nullable=False),
        sa.Column("capacity", sa.INTEGER(), nullable=False),
        sa.CheckConstraint("capacity > 0", name="quotas_capacity_check"),
        sa.PrimaryKeyConstraint("namespace", "name", "key", name="quotas_pkey"),
        postgresql_ignore_search_path=False,
    )
    op.create_table(
        "rate_policies",
        sa.Column("policy", sa.TEXT(), nullable=False),
        sa.Column("rate", sa.NUMERIC(), nullable=False),
        sa.Column("burst", sa.INTEGER(), nullable=False),
        sa.CheckConstraint("burst > 0", name="rate_policies_burst_check"),
        sa.CheckConstraint("rate > 0::numeric", name="rate_policies_rate_check"),
        sa.PrimaryKeyConstraint("policy", name="rate_policies_pkey"),
    )
    op.create_table(
        "request_keys",
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("tenant", sa.TEXT(), nullable=False),
        sa.Column("workflow", sa.TEXT(), nullable=False),
        sa.Column("key", sa.TEXT(), nullable=False),
        sa.Column("request", postgresql.JSONB(), nullable=False),
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column(
            "expires_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("'infinity'::timestamp with time zone"),
        ),
        sa.PrimaryKeyConstraint(
            "namespace",
            "tenant",
            "workflow",
            "key",
            name="request_keys_pkey",
        ),
    )
    op.create_table(
        "retention",
        sa.Column(
            "singleton",
            sa.BOOLEAN(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.Column(
            "success",
            postgresql.INTERVAL(),
            server_default=sa.text("'7 days'::interval"),
            nullable=False,
        ),
        sa.Column(
            "failure",
            postgresql.INTERVAL(),
            server_default=sa.text("'30 days'::interval"),
            nullable=False,
        ),
        sa.Column(
            "logs",
            postgresql.INTERVAL(),
            server_default=sa.text("'3 days'::interval"),
            nullable=False,
        ),
        sa.Column(
            "audit_ttl",
            postgresql.INTERVAL(),
            server_default=sa.text("'365 days'::interval"),
            nullable=False,
        ),
        sa.Column(
            "receipt_ttl",
            postgresql.INTERVAL(),
            server_default=sa.text("'90 days'::interval"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "LEAST(success, failure, logs, receipt_ttl) > '00:00:00'::interval "
            "AND audit_ttl >= receipt_ttl",
            name="retention_check",
        ),
        sa.CheckConstraint("singleton", name="retention_singleton_check"),
        sa.PrimaryKeyConstraint("singleton", name="retention_pkey"),
    )
    op.create_table(
        "schedule_catalog",
        sa.Column("build", sa.TEXT(), nullable=False),
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.Column("definition", postgresql.JSONB(), nullable=False),
        sa.PrimaryKeyConstraint("build", "name", name="schedule_catalog_pkey"),
    )
    op.create_table(
        "schedules",
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.Column("owner", sa.TEXT(), nullable=False),
        sa.Column("build", sa.TEXT()),
        sa.Column("definition", postgresql.JSONB(), nullable=False),
        sa.Column(
            "paused",
            sa.BOOLEAN(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("next_at", postgresql.TIMESTAMP(timezone=True)),
        sa.Column("pending", postgresql.TIMESTAMP(timezone=True)),
        sa.Column("merged", sa.BIGINT(), server_default=sa.text("0"), nullable=False),
        sa.Column("skipped", sa.BIGINT(), server_default=sa.text("0"), nullable=False),
        sa.Column("version", sa.BIGINT(), server_default=sa.text("1"), nullable=False),
        sa.CheckConstraint(
            "owner = ANY (ARRAY['code'::text, 'api'::text])",
            name="schedules_owner_check",
        ),
        sa.PrimaryKeyConstraint("name", name="schedules_pkey"),
        postgresql_ignore_search_path=False,
    )
    op.create_index(
        "schedule_due",
        "schedules",
        ["next_at"],
        unique=False,
        postgresql_where="(NOT paused)",
    )
    op.create_table(
        "schema_version",
        sa.Column("version", sa.INTEGER(), autoincrement=False, nullable=False),
        sa.PrimaryKeyConstraint("version", name="schema_version_pkey"),
    )
    op.create_table(
        "sessions",
        sa.Column("digest", postgresql.BYTEA(), nullable=False),
        sa.Column("subject", sa.TEXT(), nullable=False),
        sa.Column("csrf", sa.TEXT(), nullable=False),
        sa.Column(
            "expires_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("(now() + '00:30:00'::interval)"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("digest", name="sessions_pkey"),
    )
    op.create_table(
        "turns",
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("queue", sa.TEXT(), nullable=False),
        sa.Column("pool", sa.TEXT(), nullable=False),
        sa.Column("slot", sa.INTEGER(), server_default=sa.text("0")),
        sa.Column(
            "last_keys",
            postgresql.JSONB(),
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.PrimaryKeyConstraint("namespace", "queue", "pool", name="turns_pkey"),
    )
    op.create_table(
        "watchers",
        sa.Column("project", sa.TEXT(), nullable=False),
        sa.Column("build", sa.TEXT(), nullable=False),
        sa.Column("expires_at", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("project", "build", name="watchers_pkey"),
    )
    op.create_table(
        "worker_sessions",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("node", sa.TEXT()),
        sa.Column("build", sa.TEXT()),
        sa.Column("handlers", postgresql.JSONB()),
        sa.Column("active", sa.BOOLEAN(), nullable=False),
        sa.Column(
            "registered_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column("expires_at", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.Column(
            "mode",
            sa.TEXT(),
            server_default=sa.text("'SERVING'::text"),
            nullable=False,
        ),
        sa.Column(
            "ready",
            sa.BOOLEAN(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column(
            "slots",
            postgresql.JSONB(),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
        sa.Column("manifest", postgresql.JSONB()),
        sa.Column("drain_generation", sa.BIGINT()),
        sa.Column(
            "queue",
            sa.TEXT(),
            server_default=sa.text("'default'::text"),
            nullable=False,
        ),
        sa.Column("draining_at", postgresql.TIMESTAMP(timezone=True)),
        sa.CheckConstraint(
            "mode = ANY (ARRAY['SERVING'::text, 'DRAINING'::text, 'DRAINED'::text])",
            name="worker_sessions_mode_check",
        ),
        sa.PrimaryKeyConstraint("id", name="worker_sessions_pkey"),
        postgresql_ignore_search_path=False,
    )
    op.create_table(
        "buckets",
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("policy", sa.TEXT(), nullable=False),
        sa.Column("key", sa.TEXT(), nullable=False),
        sa.Column("balance", sa.NUMERIC(), nullable=False),
        sa.Column("updated", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.CheckConstraint("balance >= 0::numeric", name="buckets_balance_check"),
        sa.ForeignKeyConstraint(
            ["policy"],
            ["rate_policies.policy"],
            name="buckets_policy_fkey",
        ),
        sa.PrimaryKeyConstraint("namespace", "policy", "key", name="buckets_pkey"),
    )
    op.create_table(
        "receipts",
        sa.Column("scope", postgresql.JSONB(), nullable=False),
        sa.Column("key", sa.TEXT(), nullable=False),
        sa.Column("fingerprint", postgresql.BYTEA()),
        sa.Column("command_id", sa.UUID()),
        sa.Column("status", sa.INTEGER()),
        sa.Column("response", postgresql.JSONB()),
        sa.ForeignKeyConstraint(
            ["command_id"],
            ["management_audit.command_id"],
            name="receipts_command_id_fkey",
        ),
        sa.PrimaryKeyConstraint("scope", "key", name="receipts_pkey"),
    )
    _runs()


def _runs() -> None:
    op.create_table(
        "runs",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("tenant", sa.TEXT(), nullable=False),
        sa.Column("workflow", sa.TEXT()),
        sa.Column("version", sa.TEXT(), server_default=sa.text("'1'::text")),
        sa.Column("workflow_id", sa.TEXT()),
        sa.Column("source_run", sa.UUID()),
        sa.Column("input", postgresql.JSONB(), nullable=False),
        sa.Column(
            "status",
            sa.TEXT(),
            server_default=sa.text("'QUEUED'::text"),
            nullable=False,
        ),
        sa.Column("revision", sa.BIGINT(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "eligible_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column(
            "queue_deadline",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("'infinity'::timestamp with time zone"),
        ),
        sa.Column("started_at", postgresql.TIMESTAMP(timezone=True)),
        sa.Column(
            "deadline_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("'infinity'::timestamp with time zone"),
        ),
        sa.Column("intent", sa.TEXT()),
        sa.Column("result", postgresql.JSONB()),
        sa.Column("closed_at", postgresql.TIMESTAMP(timezone=True)),
        sa.Column("required_revision", sa.BIGINT(), server_default=sa.text("1")),
        sa.Column(
            "protocol_version",
            sa.TEXT(),
            server_default=sa.text("'1.0'::text"),
            nullable=False,
        ),
        sa.Column("registration", sa.TEXT()),
        sa.Column("workflow_ms", sa.BIGINT()),
        sa.Column("active_key", postgresql.JSONB()),
        sa.Column("closing", postgresql.JSONB()),
        sa.Column("compensation_step", sa.TEXT()),
        sa.Column(
            "stopped",
            sa.BOOLEAN(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column("quota_name", sa.TEXT()),
        sa.Column("quota_key", sa.TEXT()),
        sa.Column("resource_key", sa.TEXT()),
        sa.Column("lock_ticket", sa.BIGINT()),
        sa.Column("purged_at", postgresql.TIMESTAMP(timezone=True)),
        sa.CheckConstraint(
            "(closed_at IS NOT NULL) = (status = ANY (ARRAY['SUCCEEDED'::text, "
            "'FAILED'::text, 'CANCELLED'::text, 'TIMED_OUT'::text]))",
            name="runs_check",
        ),
        sa.CheckConstraint("namespace <> ''::text", name="runs_namespace_check"),
        sa.CheckConstraint(
            "status = ANY (ARRAY['QUEUED'::text, 'RUNNING'::text, "
            "'WAITING'::text, 'NEEDS_REVIEW'::text, 'NON_DETERMINISTIC'::text, "
            "'SUCCEEDED'::text, 'FAILED'::text, 'CANCELLED'::text, "
            "'TIMED_OUT'::text, 'CANCELLING'::text])",
            name="runs_status_check",
        ),
        sa.CheckConstraint("tenant <> ''::text", name="runs_tenant_check"),
        sa.CheckConstraint("revision >= 0", name="runs_revision_check"),
        sa.ForeignKeyConstraint(
            ["registration"],
            ["catalog.registration_id"],
            name="runs_registration_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["workflow"],
            ["catalog.name"],
            name="runs_workflow_fkey",
        ),
        sa.PrimaryKeyConstraint("run_id", name="runs_pkey"),
        postgresql_ignore_search_path=False,
    )
    op.create_index(
        "active_work",
        "runs",
        ["namespace", "tenant", "workflow", "active_key"],
        unique=True,
        postgresql_where="((closed_at IS NULL) AND (active_key IS NOT NULL))",
    )
    op.create_index(
        "cleanup_due",
        "runs",
        ["closed_at", "run_id"],
        unique=False,
        postgresql_where="((purged_at IS NULL) AND (closed_at IS NOT NULL))",
    )
    op.create_index(
        "closed",
        "runs",
        ["closed_at", "run_id"],
        unique=False,
        postgresql_where="(closed_at IS NOT NULL)",
    )
    op.create_index(
        "open_locks",
        "runs",
        ["namespace", "resource_key", "lock_ticket"],
        unique=False,
        postgresql_where="((closed_at IS NULL) AND (resource_key IS NOT NULL))",
    )
    op.create_index(
        "pending_expiry",
        "runs",
        ["queue_deadline"],
        unique=False,
        postgresql_where="((started_at IS NULL) AND (closed_at IS NULL))",
    )
    op.create_index(
        "recent",
        "runs",
        ["namespace", "tenant", sa.literal_column("eligible_at DESC"), "run_id"],
        unique=False,
    )
    op.create_index(
        "running_expiry",
        "runs",
        ["deadline_at"],
        unique=False,
        postgresql_where="(closed_at IS NULL)",
    )
    op.create_table(
        "children",
        sa.Column("parent", sa.UUID(), nullable=False),
        sa.Column("path", sa.TEXT(), nullable=False),
        sa.Column("group_step", sa.TEXT()),
        sa.Column("ordinal", sa.INTEGER()),
        sa.Column("child", sa.UUID()),
        sa.Column("outcome", postgresql.JSONB()),
        sa.Column(
            "in_window",
            sa.BOOLEAN(),
            server_default=sa.text("true"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(["child"], ["runs.run_id"], name="children_child_fkey"),
        sa.ForeignKeyConstraint(
            ["parent"],
            ["runs.run_id"],
            name="children_parent_fkey",
        ),
        sa.PrimaryKeyConstraint("parent", "path", name="children_pkey"),
        sa.UniqueConstraint(
            "child",
            name="children_child_key",
            postgresql_nulls_not_distinct=False,
        ),
        sa.UniqueConstraint(
            "parent",
            "group_step",
            "ordinal",
            name="children_parent_group_step_ordinal_key",
            postgresql_nulls_not_distinct=False,
        ),
    )
    op.create_table(
        "graph_nodes",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("step_id", sa.TEXT(), nullable=False),
        sa.Column("label", sa.TEXT()),
        sa.Column("predecessors", postgresql.ARRAY(sa.TEXT())),
        sa.Column("intervals", postgresql.JSONB()),
        sa.Column("child_run_id", sa.UUID()),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["runs.run_id"],
            name="graph_nodes_run_id_fkey",
        ),
        sa.PrimaryKeyConstraint("run_id", "step_id", name="graph_nodes_pkey"),
    )
    op.create_table(
        "manual_operations",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("volume_id", sa.TEXT(), nullable=False),
        sa.Column("actor", sa.TEXT(), nullable=False),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["runs.run_id"],
            name="manual_operations_run_id_fkey",
        ),
        sa.PrimaryKeyConstraint("run_id", name="manual_operations_pkey"),
    )
    op.create_table(
        "rerun_positions",
        sa.Column("source", sa.UUID(), nullable=False),
        sa.Column("target", sa.UUID(), nullable=False),
        sa.Column("ordinal", sa.INTEGER()),
        sa.ForeignKeyConstraint(
            ["source"],
            ["runs.run_id"],
            name="rerun_positions_source_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["target"],
            ["runs.run_id"],
            name="rerun_positions_target_fkey",
        ),
        sa.PrimaryKeyConstraint("source", "target", name="rerun_positions_pkey"),
    )
    op.create_table(
        "reruns",
        sa.Column("source", sa.UUID(), nullable=False),
        sa.Column("request_key", sa.TEXT(), nullable=False),
        sa.Column("request", postgresql.JSONB()),
        sa.Column("target", sa.UUID()),
        sa.ForeignKeyConstraint(["source"], ["runs.run_id"], name="reruns_source_fkey"),
        sa.ForeignKeyConstraint(["target"], ["runs.run_id"], name="reruns_target_fkey"),
        sa.PrimaryKeyConstraint("source", "request_key", name="reruns_pkey"),
    )
    op.create_table(
        "reservations",
        sa.Column("namespace", sa.TEXT(), nullable=False),
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.Column("key", sa.TEXT(), nullable=False),
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.ForeignKeyConstraint(
            ["namespace", "name", "key"],
            ["quotas.namespace", "quotas.name", "quotas.key"],
            name="reservations_namespace_name_key_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["runs.run_id"],
            name="reservations_run_id_fkey",
        ),
        sa.PrimaryKeyConstraint(
            "namespace",
            "name",
            "key",
            "run_id",
            name="reservations_pkey",
        ),
    )
    op.create_table(
        "schedule_slots",
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.Column(
            "scheduled_at_utc",
            postgresql.TIMESTAMP(timezone=True),
            nullable=False,
        ),
        sa.Column("run_id", sa.UUID()),
        sa.ForeignKeyConstraint(
            ["name"],
            ["schedules.name"],
            name="schedule_slots_name_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["runs.run_id"],
            name="schedule_slots_run_id_fkey",
        ),
        sa.PrimaryKeyConstraint("name", "scheduled_at_utc", name="schedule_slots_pkey"),
        sa.UniqueConstraint(
            "run_id",
            name="schedule_slots_run_id_key",
            postgresql_nulls_not_distinct=False,
        ),
    )
    op.create_table(
        "signals",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("signal_id", sa.TEXT(), nullable=False),
        sa.Column("schema_id", sa.TEXT(), nullable=False),
        sa.Column("payload", postgresql.JSONB(), nullable=False),
        sa.Column("seq", sa.BIGINT()),
        sa.Column("consumed", sa.TEXT()),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["runs.run_id"],
            name="signals_run_id_fkey",
        ),
        sa.PrimaryKeyConstraint("run_id", "signal_id", name="signals_pkey"),
        sa.UniqueConstraint(
            "run_id",
            "consumed",
            name="signals_run_id_consumed_key",
            postgresql_nulls_not_distinct=False,
        ),
    )
    op.create_table(
        "steps",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("step_id", sa.TEXT(), nullable=False),
        sa.Column("handler", sa.TEXT()),
        sa.Column("input", postgresql.JSONB()),
        sa.Column("position", sa.BIGINT()),
        sa.Column("effect_id", sa.TEXT()),
        sa.Column("policy", postgresql.JSONB()),
        sa.Column("state", sa.TEXT()),
        sa.Column("epoch", sa.BIGINT(), server_default=sa.text("0")),
        sa.Column("calls", sa.INTEGER(), server_default=sa.text("0")),
        sa.Column("result", postgresql.JSONB()),
        sa.Column("original", sa.TEXT()),
        sa.Column(
            "pending_unknown",
            sa.BOOLEAN(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "state = ANY (ARRAY['READY'::text, 'RUNNING'::text, "
            "'WAITING'::text, 'RETRY_WAIT'::text, 'DONE'::text, "
            "'NEEDS_REVIEW'::text, 'CANCELLED'::text])",
            name="steps_state_check",
        ),
        sa.CheckConstraint("calls >= 0", name="steps_calls_check"),
        sa.CheckConstraint("epoch >= 0", name="steps_epoch_check"),
        sa.ForeignKeyConstraint(
            ["handler"],
            ["catalog.name"],
            name="steps_handler_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["run_id", "original"],
            ["steps.run_id", "steps.step_id"],
            name="steps_run_id_original_fkey",
        ),
        sa.ForeignKeyConstraint(["run_id"], ["runs.run_id"], name="steps_run_id_fkey"),
        sa.PrimaryKeyConstraint("run_id", "step_id", name="steps_pkey"),
        postgresql_ignore_search_path=False,
    )
    op.create_table(
        "audit",
        sa.Column("decision", sa.UUID(), nullable=False),
        sa.Column("run_id", sa.UUID()),
        sa.Column("step_id", sa.TEXT()),
        sa.Column("actor", sa.TEXT()),
        sa.Column("reason", sa.TEXT()),
        sa.Column("request", postgresql.JSONB()),
        sa.Column(
            "at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.ForeignKeyConstraint(
            ["run_id", "step_id"],
            ["steps.run_id", "steps.step_id"],
            name="audit_run_id_step_id_fkey",
        ),
        sa.PrimaryKeyConstraint("decision", name="audit_pkey"),
    )
    op.create_table(
        "commands",
        sa.Column(
            "command_id",
            sa.UUID(),
            server_default=sa.text("gen_random_uuid()"),
            nullable=False,
        ),
        sa.Column("run_id", sa.UUID()),
        sa.Column("step_id", sa.TEXT()),
        sa.Column("namespace", sa.TEXT()),
        sa.Column("queue", sa.TEXT(), server_default=sa.text("'default'::text")),
        sa.Column("pool", sa.TEXT()),
        sa.Column("priority", sa.INTEGER(), server_default=sa.text("0")),
        sa.Column("due_at", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("dispatch_no", sa.BIGINT()),
        sa.Column("state", sa.TEXT(), server_default=sa.text("'READY'::text")),
        sa.Column(
            "fair",
            sa.TEXT(),
            server_default=sa.text("''::text"),
            nullable=False,
        ),
        sa.Column("registration", sa.TEXT()),
        sa.Column("rate_policy", sa.TEXT()),
        sa.Column("rate_key", sa.TEXT()),
        sa.Column("retry_at", postgresql.TIMESTAMP(timezone=True)),
        sa.Column(
            "queued_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.CheckConstraint(
            "state = ANY (ARRAY['READY'::text, 'CLAIMED'::text, 'DONE'::text, "
            "'LOST'::text, 'CANCELLED'::text])",
            name="commands_state_check",
        ),
        sa.CheckConstraint("dispatch_no > 0", name="commands_dispatch_no_check"),
        sa.ForeignKeyConstraint(
            ["run_id", "step_id"],
            ["steps.run_id", "steps.step_id"],
            name="commands_run_id_step_id_fkey",
        ),
        sa.PrimaryKeyConstraint("command_id", name="commands_pkey"),
        sa.UniqueConstraint(
            "run_id",
            "step_id",
            "command_id",
            name="commands_run_id_step_id_command_id_key",
            postgresql_nulls_not_distinct=False,
        ),
        sa.UniqueConstraint(
            "run_id",
            "step_id",
            "dispatch_no",
            name="commands_run_id_step_id_dispatch_no_key",
            postgresql_nulls_not_distinct=False,
        ),
        postgresql_ignore_search_path=False,
    )
    op.create_index(
        "due_commands",
        "commands",
        ["namespace", "queue", "pool", "priority", "due_at", "command_id"],
        unique=False,
        postgresql_where="(state = 'READY'::text)",
    )
    op.create_index(
        "fair_ready",
        "commands",
        ["namespace", "queue", "pool", "priority", "fair", "due_at", "command_id"],
        unique=False,
        postgresql_where="(state = 'READY'::text)",
    )
    op.create_index(
        "live_command",
        "commands",
        ["run_id", "step_id"],
        unique=True,
        postgresql_where="(state = ANY (ARRAY['READY'::text, 'CLAIMED'::text]))",
    )
    op.create_table(
        "compensations",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("step_id", sa.TEXT(), nullable=False),
        sa.Column("mode", sa.TEXT()),
        sa.Column("state", sa.TEXT(), server_default=sa.text("'PENDING'::text")),
        sa.CheckConstraint(
            "mode = ANY (ARRAY['STOP'::text, 'CONTINUE'::text])",
            name="compensations_mode_check",
        ),
        sa.ForeignKeyConstraint(
            ["run_id", "step_id"],
            ["steps.run_id", "steps.step_id"],
            name="compensations_run_id_step_id_fkey",
        ),
        sa.PrimaryKeyConstraint("run_id", "step_id", name="compensations_pkey"),
    )
    op.create_table(
        "timers",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("step_id", sa.TEXT(), nullable=False),
        sa.Column(
            "generation",
            sa.BIGINT(),
            server_default=sa.text("1"),
            autoincrement=False,
            nullable=False,
        ),
        sa.Column("due_at", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.Column("state", sa.TEXT(), server_default=sa.text("'ARMED'::text")),
        sa.CheckConstraint(
            "state = ANY (ARRAY['ARMED'::text, 'FIRED'::text, 'CANCELLED'::text])",
            name="timers_state_check",
        ),
        sa.ForeignKeyConstraint(
            ["run_id", "step_id"],
            ["steps.run_id", "steps.step_id"],
            name="timers_run_id_step_id_fkey",
        ),
        sa.PrimaryKeyConstraint("run_id", "step_id", "generation", name="timers_pkey"),
    )
    op.create_index(
        "due_timers",
        "timers",
        ["due_at", "run_id"],
        unique=False,
        postgresql_where="(state = 'ARMED'::text)",
    )
    op.create_table(
        "attempts",
        sa.Column("attempt_id", sa.UUID(), nullable=False),
        sa.Column("run_id", sa.UUID()),
        sa.Column("step_id", sa.TEXT()),
        sa.Column("command_id", sa.UUID()),
        sa.Column("session_id", sa.UUID()),
        sa.Column("build", sa.TEXT()),
        sa.Column("generation", sa.BIGINT()),
        sa.Column("base_revision", sa.BIGINT()),
        sa.Column("epoch", sa.BIGINT()),
        sa.Column("lease_until", postgresql.TIMESTAMP(timezone=True), nullable=False),
        sa.Column(
            "attempt_deadline",
            postgresql.TIMESTAMP(timezone=True),
            nullable=False,
        ),
        sa.Column("token", postgresql.JSONB(), nullable=False),
        sa.Column("state", sa.TEXT()),
        sa.Column("message", postgresql.JSONB()),
        sa.Column("ack", postgresql.JSONB()),
        sa.Column(
            "began_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column("ended_at", postgresql.TIMESTAMP(timezone=True)),
        sa.Column(
            "trace_id",
            sa.TEXT(),
            sa.Computed(
                "replace((attempt_id)::text, '-'::text, ''::text)",
                persisted=True,
            ),
        ),
        sa.CheckConstraint(
            "state = ANY (ARRAY['RUNNING'::text, 'LOST'::text, 'DONE'::text])",
            name="attempts_state_check",
        ),
        sa.CheckConstraint("base_revision > 0", name="attempts_base_revision_check"),
        sa.CheckConstraint("epoch > 0", name="attempts_epoch_check"),
        sa.ForeignKeyConstraint(
            ["run_id", "step_id", "command_id"],
            ["commands.run_id", "commands.step_id", "commands.command_id"],
            name="attempts_run_id_step_id_command_id_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["session_id"],
            ["worker_sessions.id"],
            name="attempts_session_id_fkey",
        ),
        sa.PrimaryKeyConstraint("attempt_id", name="attempts_pkey"),
        sa.UniqueConstraint(
            "command_id",
            name="attempts_command_id_key",
            postgresql_nulls_not_distinct=False,
        ),
        sa.UniqueConstraint(
            "run_id",
            "attempt_id",
            name="attempts_run_id_attempt_id_key",
            postgresql_nulls_not_distinct=False,
        ),
        sa.UniqueConstraint(
            "run_id",
            "step_id",
            "epoch",
            name="attempts_run_id_step_id_epoch_key",
            postgresql_nulls_not_distinct=False,
        ),
        postgresql_ignore_search_path=False,
    )
    op.create_index(
        "attempt_timeline",
        "attempts",
        ["run_id", "began_at"],
        unique=False,
    )
    op.create_index(
        "expired",
        "attempts",
        ["lease_until", "attempt_id"],
        unique=False,
        postgresql_where="(state = 'RUNNING'::text)",
    )
    op.create_index(
        "live_attempt",
        "attempts",
        ["run_id", "step_id"],
        unique=True,
        postgresql_where="(state = 'RUNNING'::text)",
    )
    op.create_table(
        "conflicts",
        sa.Column("attempt_id", sa.UUID()),
        sa.Column(
            "at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.ForeignKeyConstraint(
            ["attempt_id"],
            ["attempts.attempt_id"],
            name="conflicts_attempt_id_fkey",
        ),
    )
    op.create_table(
        "history",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("seq", sa.BIGINT(), autoincrement=False, nullable=False),
        sa.Column(
            "at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.Column("version", sa.INTEGER(), server_default=sa.text("1")),
        sa.Column("data", postgresql.JSONB(), nullable=False),
        sa.Column("attempt_id", sa.UUID()),
        sa.Column("registration", sa.TEXT()),
        sa.CheckConstraint("seq > 0", name="history_seq_check"),
        sa.ForeignKeyConstraint(
            ["registration"],
            ["catalog.registration_id"],
            name="history_registration_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["run_id", "attempt_id"],
            ["attempts.run_id", "attempts.attempt_id"],
            name="history_run_id_attempt_id_fkey",
        ),
        sa.ForeignKeyConstraint(
            ["run_id"],
            ["runs.run_id"],
            name="history_run_id_fkey",
        ),
        sa.PrimaryKeyConstraint("run_id", "seq", name="history_pkey"),
    )
    op.create_table(
        "log_buffers",
        sa.Column("attempt_id", sa.UUID(), nullable=False),
        sa.Column("last_batch_at", postgresql.TIMESTAMP(timezone=True)),
        sa.Column("incomplete", sa.BOOLEAN()),
        sa.Column("entries", postgresql.JSONB()),
        sa.Column("expires_at", postgresql.TIMESTAMP(timezone=True)),
        sa.CheckConstraint(
            "jsonb_array_length(entries) <= 500 AND "
            "octet_length(entries::text) <= 262144",
            name="log_buffers_entries_check",
        ),
        sa.ForeignKeyConstraint(
            ["attempt_id"],
            ["attempts.attempt_id"],
            name="log_buffers_attempt_id_fkey",
        ),
        sa.PrimaryKeyConstraint("attempt_id", name="log_buffers_pkey"),
    )
    op.create_table(
        "permit_requests",
        sa.Column("attempt_id", sa.UUID(), nullable=False),
        sa.Column("correlation", sa.TEXT(), nullable=False),
        sa.Column("policy", sa.TEXT(), nullable=False),
        sa.Column("key", sa.TEXT(), nullable=False),
        sa.ForeignKeyConstraint(
            ["attempt_id"],
            ["attempts.attempt_id"],
            name="permit_requests_attempt_id_fkey",
        ),
        sa.PrimaryKeyConstraint(
            "attempt_id",
            "correlation",
            name="permit_requests_pkey",
        ),
    )
    op.create_table(
        "permits",
        sa.Column("attempt_id", sa.UUID(), nullable=False),
        sa.Column("correlation", sa.TEXT(), nullable=False),
        sa.Column("policy", sa.TEXT()),
        sa.Column("key", sa.TEXT()),
        sa.Column("charged", sa.BOOLEAN()),
        sa.Column(
            "granted_at",
            postgresql.TIMESTAMP(timezone=True),
            server_default=sa.text("clock_timestamp()"),
        ),
        sa.ForeignKeyConstraint(
            ["attempt_id"],
            ["attempts.attempt_id"],
            name="permits_attempt_id_fkey",
        ),
        sa.PrimaryKeyConstraint("attempt_id", "correlation", name="permits_pkey"),
    )


def _routines() -> None:
    # Preserve PostgreSQL function bodies verbatim, including dollar quotes and
    # percent signs.
    op.get_bind().exec_driver_sql(
        files("queuecumber.backends.postgresql.sql")
        .joinpath("migrations", "0001_journal.sql")
        .read_text(encoding="utf-8"),
        execution_options={"no_parameters": True},
    )
