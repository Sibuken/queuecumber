"""Baseline PostgreSQL journal, compatible with Queuecumber 0.1.0."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001_journal"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    if sa.inspect(bind).has_table("schema_version", schema="queuecumber"):
        _validate_legacy(bind)
        return
    op.execute(sa.schema.CreateSequence(sa.Sequence("lock_order")))
    _tables()
    op.execute(
        sa.table("schema_version", sa.column("version", sa.Integer()))
        .insert()
        .values(version=1)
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
        .values(namespace="cloud", worker_group="cloud", build="001", generation=1)
    )
    op.execute(sa.table("retention").insert().values())
    _routines()


def downgrade() -> None:
    raise RuntimeError(
        "The journal contains durable history. Restore a backup to roll back."
    )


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
        raise ValueError(f"Incomplete 0.1.0 journal, missing tables {sorted(missing)}")
    if not bind.exec_driver_sql("""
        select to_regprocedure('queuecumber.apply(text,jsonb)') is not null
           and to_regprocedure('queuecumber.wake_demand(text,text)') is not null
           and to_regclass('queuecumber.lock_order') is not null
    """).scalar_one():
        raise ValueError("Incomplete 0.1.0 journal routines")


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
            "subject", "cluster", "namespace", "tenant", name="cluster_pages_pkey"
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
            "namespace", "tenant", "name", name="destinations_pkey"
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
            "subject", "cluster", "namespace", "tenant", name="grants_pkey"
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
            "namespace", "tenant", "workflow", "key", name="request_keys_pkey"
        ),
    )
    op.create_table(
        "retention",
        sa.Column(
            "singleton", sa.BOOLEAN(), server_default=sa.text("true"), nullable=False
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
            "LEAST(success, failure, logs, receipt_ttl) > '00:00:00'::interval AND audit_ttl >= receipt_ttl",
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
            "paused", sa.BOOLEAN(), server_default=sa.text("false"), nullable=False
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
            "last_keys", postgresql.JSONB(), server_default=sa.text("'{}'::jsonb")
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
            "mode", sa.TEXT(), server_default=sa.text("'SERVING'::text"), nullable=False
        ),
        sa.Column(
            "ready", sa.BOOLEAN(), server_default=sa.text("false"), nullable=False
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
            ["policy"], ["rate_policies.policy"], name="buckets_policy_fkey"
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
            "stopped", sa.BOOLEAN(), server_default=sa.text("false"), nullable=False
        ),
        sa.Column("quota_name", sa.TEXT()),
        sa.Column("quota_key", sa.TEXT()),
        sa.Column("resource_key", sa.TEXT()),
        sa.Column("lock_ticket", sa.BIGINT()),
        sa.Column("purged_at", postgresql.TIMESTAMP(timezone=True)),
        sa.CheckConstraint(
            "(closed_at IS NOT NULL) = (status = ANY (ARRAY['SUCCEEDED'::text, 'FAILED'::text, 'CANCELLED'::text, 'TIMED_OUT'::text]))",
            name="runs_check",
        ),
        sa.CheckConstraint("namespace <> ''::text", name="runs_namespace_check"),
        sa.CheckConstraint(
            "status = ANY (ARRAY['QUEUED'::text, 'RUNNING'::text, 'WAITING'::text, 'NEEDS_REVIEW'::text, 'NON_DETERMINISTIC'::text, 'SUCCEEDED'::text, 'FAILED'::text, 'CANCELLED'::text, 'TIMED_OUT'::text, 'CANCELLING'::text])",
            name="runs_status_check",
        ),
        sa.CheckConstraint("tenant <> ''::text", name="runs_tenant_check"),
        sa.CheckConstraint("revision >= 0", name="runs_revision_check"),
        sa.ForeignKeyConstraint(
            ["registration"], ["catalog.registration_id"], name="runs_registration_fkey"
        ),
        sa.ForeignKeyConstraint(
            ["workflow"], ["catalog.name"], name="runs_workflow_fkey"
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
            "in_window", sa.BOOLEAN(), server_default=sa.text("true"), nullable=False
        ),
        sa.ForeignKeyConstraint(["child"], ["runs.run_id"], name="children_child_fkey"),
        sa.ForeignKeyConstraint(
            ["parent"], ["runs.run_id"], name="children_parent_fkey"
        ),
        sa.PrimaryKeyConstraint("parent", "path", name="children_pkey"),
        sa.UniqueConstraint(
            "child", name="children_child_key", postgresql_nulls_not_distinct=False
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
            ["run_id"], ["runs.run_id"], name="graph_nodes_run_id_fkey"
        ),
        sa.PrimaryKeyConstraint("run_id", "step_id", name="graph_nodes_pkey"),
    )
    op.create_table(
        "manual_operations",
        sa.Column("run_id", sa.UUID(), nullable=False),
        sa.Column("volume_id", sa.TEXT(), nullable=False),
        sa.Column("actor", sa.TEXT(), nullable=False),
        sa.ForeignKeyConstraint(
            ["run_id"], ["runs.run_id"], name="manual_operations_run_id_fkey"
        ),
        sa.PrimaryKeyConstraint("run_id", name="manual_operations_pkey"),
    )
    op.create_table(
        "rerun_positions",
        sa.Column("source", sa.UUID(), nullable=False),
        sa.Column("target", sa.UUID(), nullable=False),
        sa.Column("ordinal", sa.INTEGER()),
        sa.ForeignKeyConstraint(
            ["source"], ["runs.run_id"], name="rerun_positions_source_fkey"
        ),
        sa.ForeignKeyConstraint(
            ["target"], ["runs.run_id"], name="rerun_positions_target_fkey"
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
            ["run_id"], ["runs.run_id"], name="reservations_run_id_fkey"
        ),
        sa.PrimaryKeyConstraint(
            "namespace", "name", "key", "run_id", name="reservations_pkey"
        ),
    )
    op.create_table(
        "schedule_slots",
        sa.Column("name", sa.TEXT(), nullable=False),
        sa.Column(
            "scheduled_at_utc", postgresql.TIMESTAMP(timezone=True), nullable=False
        ),
        sa.Column("run_id", sa.UUID()),
        sa.ForeignKeyConstraint(
            ["name"], ["schedules.name"], name="schedule_slots_name_fkey"
        ),
        sa.ForeignKeyConstraint(
            ["run_id"], ["runs.run_id"], name="schedule_slots_run_id_fkey"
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
            ["run_id"], ["runs.run_id"], name="signals_run_id_fkey"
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
            "state = ANY (ARRAY['READY'::text, 'RUNNING'::text, 'WAITING'::text, 'RETRY_WAIT'::text, 'DONE'::text, 'NEEDS_REVIEW'::text, 'CANCELLED'::text])",
            name="steps_state_check",
        ),
        sa.CheckConstraint("calls >= 0", name="steps_calls_check"),
        sa.CheckConstraint("epoch >= 0", name="steps_epoch_check"),
        sa.ForeignKeyConstraint(
            ["handler"], ["catalog.name"], name="steps_handler_fkey"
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
            "fair", sa.TEXT(), server_default=sa.text("''::text"), nullable=False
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
            "state = ANY (ARRAY['READY'::text, 'CLAIMED'::text, 'DONE'::text, 'LOST'::text, 'CANCELLED'::text])",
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
            "attempt_deadline", postgresql.TIMESTAMP(timezone=True), nullable=False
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
                "replace((attempt_id)::text, '-'::text, ''::text)", persisted=True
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
            ["session_id"], ["worker_sessions.id"], name="attempts_session_id_fkey"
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
        "attempt_timeline", "attempts", ["run_id", "began_at"], unique=False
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
            ["attempt_id"], ["attempts.attempt_id"], name="conflicts_attempt_id_fkey"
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
            ["run_id"], ["runs.run_id"], name="history_run_id_fkey"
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
            "jsonb_array_length(entries) <= 500 AND octet_length(entries::text) <= 262144",
            name="log_buffers_entries_check",
        ),
        sa.ForeignKeyConstraint(
            ["attempt_id"], ["attempts.attempt_id"], name="log_buffers_attempt_id_fkey"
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
            "attempt_id", "correlation", name="permit_requests_pkey"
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
            ["attempt_id"], ["attempts.attempt_id"], name="permits_attempt_id_fkey"
        ),
        sa.PrimaryKeyConstraint("attempt_id", "correlation", name="permits_pkey"),
    )


def _routines() -> None:
    # Preserve PostgreSQL function bodies verbatim, including dollar quotes and percent signs.
    op.get_bind().exec_driver_sql(
        r"""
create or replace function emit(r uuid,e jsonb,a uuid default null) returns void language plpgsql as $$
declare n bigint;
begin
 update runs set revision=revision+1 where run_id=r returning revision into strict n;
 insert into history(run_id,seq,data,attempt_id) values(r,n,e,a);
end$$;

create or replace function enqueue(r uuid,s text,delay_ms bigint default 0) returns void language plpgsql as $$
begin
 update steps set state=case when delay_ms>0 then 'RETRY_WAIT' else 'READY' end where run_id=r and step_id=s;
 insert into commands(run_id,step_id,namespace,pool,due_at,dispatch_no)
 select r,s,namespace,case when s='' then 'workflow' else 'async_io' end,
 clock_timestamp()+delay_ms*interval '1 millisecond',
 (select coalesce(max(dispatch_no),0)+1 from commands where run_id=r and step_id=s)
 from runs where run_id=r;
 perform pg_notify('queuecumber_ready','');
end$$;

create or replace function submit(j jsonb) returns jsonb language plpgsql as $$
declare r uuid:=(j->>'run')::uuid; w text:=j->>'workflow'; req jsonb:=j-'run'; prior request_keys;
begin
 if not exists(select from catalog where name=w and definition->>'kind'='workflow'
 and (not j?'registration' or registration_id=j->>'registration')) then raise exception 'unknown workflow'; end if;
 insert into request_keys(namespace,tenant,workflow,key,request,run_id)
 values(j->>'namespace',j->>'tenant',w,j->>'key',req,r) on conflict do nothing;
 if not found then
  select * into strict prior from request_keys where namespace=j->>'namespace' and tenant=j->>'tenant' and workflow=w and key=j->>'key' for update;
  if prior.request<>req then raise exception 'key conflict'; end if;
  return to_jsonb(prior.run_id);
 end if;
 insert into runs(run_id,namespace,tenant,workflow,workflow_id,input)
 values(r,j->>'namespace',j->>'tenant',w,coalesce(j->>'workflow_id',r::text),j->'input');
 perform emit(r,jsonb_build_object('event','WorkflowStarted','input',j->'input'));
 insert into steps(run_id,step_id,handler,input,position) values(r,'',w,j->'input',1);
 perform enqueue(r,'');
 return to_jsonb(r);
end$$;

create or replace function claim(j jsonb) returns jsonb language plpgsql as $$
declare
 u worker_sessions; g deployments; c commands; s steps; x runs; t timestamptz;
 cursor_row record; class record; ms bigint; max_active int;
 parent_id uuid; a uuid:=gen_random_uuid(); tok jsonb; h jsonb; lim timestamptz;
begin
 select * into strict g from deployments where namespace='cloud' and worker_group='cloud' for share;
 select * into u from worker_sessions where id=(j->>'session')::uuid and active and build=g.build for share;
 if not found then return null; end if;
 if u.expires_at<=clock_timestamp() or u.mode<>'SERVING' then return null; end if;
 select * into cursor_row from turns where namespace=g.namespace and queue=u.queue and pool=j->>'pool' for update skip locked;
 if not found then return null; end if;
 -- Each successful admission advances past empty classes, never accumulating debt.
 for class in select weight,min(offset_no) distance from generate_series(0,11) offset_no
  cross join lateral (select (array[2,2,2,2,2,2,2,2,1,1,1,0])[1+((cursor_row.slot+offset_no)%12)] weight) w
  group by weight order by distance loop
 for c in select q.* from commands q join runs y on y.run_id=q.run_id
  join steps st on st.run_id=q.run_id and st.step_id=q.step_id
  join routes rt on rt.name=st.handler and rt.registration_id=q.registration and rt.queue=q.queue and rt.pool=q.pool
  where q.namespace=g.namespace and q.pool=j->>'pool' and q.queue=u.queue and q.priority=class.weight
  and q.state='READY' and q.due_at<=statement_timestamp() and coalesce(q.retry_at,'-infinity')<=statement_timestamp()
  and u.handlers ? st.handler and (u.manifest is null or u.manifest->>st.handler=q.registration)
  and y.closed_at is null and y.deadline_at>statement_timestamp() and (y.started_at is not null or y.queue_deadline>statement_timestamp())
  and blocked(y) is null
  order by (q.fair<=coalesce(cursor_row.last_keys->>class.weight::text,'')),q.fair,q.due_at,q.command_id limit 32 loop
  select capacity into max_active from quotas l join runs y on y.namespace=l.namespace and y.quota_name=l.name and y.quota_key=l.key
   where y.run_id=c.run_id and y.started_at is null for update of l skip locked;
  select parent into parent_id from children where child=c.run_id;
  if found and exists(select from runs where run_id=c.run_id and started_at is null) then
   perform from runs where run_id=parent_id and intent is null and closed_at is null for update skip locked;
   if not found then continue; end if;
  end if;
  select * into x from runs where run_id=c.run_id and status in ('QUEUED','RUNNING','WAITING') for update skip locked;
  if not found then continue; end if;
  select * into s from steps where run_id=x.run_id and step_id=c.step_id and state in ('READY','RETRY_WAIT') for update skip locked;
  if not found or not (u.handlers ? s.handler) then continue; end if;
  perform from commands where command_id=c.command_id and state='READY' for update skip locked;
  if not found then continue; end if;
  t:=clock_timestamp();
  if u.expires_at<=t or c.due_at>t or x.deadline_at<=t or (x.started_at is null and x.queue_deadline<=t) then continue; end if;
  if blocked(x) is not null then continue; end if;
  if x.started_at is null and x.quota_name is not null then
   if max_active is null then continue; end if;
   insert into reservations values(x.namespace,x.quota_name,x.quota_key,x.run_id);
  end if;
  if c.rate_policy is not null then
   ms:=spend(x.namespace,c.rate_policy,c.rate_key);
   if ms>0 then
    update commands set retry_at=clock_timestamp()+ms*interval '1 ms' where command_id=c.command_id;
    continue;
   end if;
  end if;
  update turns set slot=(cursor_row.slot+class.distance+1)%12,
    last_keys=last_keys||jsonb_build_object(class.weight::text,c.fair)
   where namespace=g.namespace and queue=u.queue and pool=c.pool;
  if x.started_at is null and x.workflow_ms is not null then x.deadline_at:=t+x.workflow_ms*interval '1 ms'; end if;
  lim:=least(x.deadline_at,t+coalesce((s.policy->>'attempt_ms')::bigint,120000)*interval '1 ms');
  update runs set deadline_at=x.deadline_at,started_at=coalesce(started_at,t),status='RUNNING' where run_id=x.run_id;
  update steps set epoch=epoch+1,calls=calls+1,state='RUNNING' where run_id=x.run_id and step_id=c.step_id returning * into s;
  update commands set state='CLAIMED' where command_id=c.command_id;
  tok:=jsonb_build_object('run_id',x.run_id,'namespace',x.namespace,'tenant_id',x.tenant,'command_id',c.command_id,
    'attempt_id',a,'epoch',s.epoch,'step_id',s.step_id);
  insert into attempts(attempt_id,run_id,step_id,command_id,session_id,build,generation,base_revision,epoch,lease_until,attempt_deadline,token,state)
  values(a,x.run_id,s.step_id,c.command_id,u.id,u.build,g.generation,x.revision,s.epoch,least(t+interval '30 seconds',lim),lim,tok,'RUNNING');
  if c.rate_policy is not null then
   insert into permits(attempt_id,correlation,policy,key,charged) values(a,'start',c.rate_policy,c.rate_key,true);
  end if;
  if s.step_id='' then
   select jsonb_agg(data||case when registration is null then '{}'::jsonb else jsonb_build_object('registration',registration) end||jsonb_build_object('seq',seq,'at',floor(extract(epoch from at)*1000),'attempt',attempt_id) order by seq) into h from history where run_id=x.run_id;
  end if;
  return jsonb_build_object('token',tok,'session',u.id,'base',x.revision,'history',h,'handler',s.handler,'input',s.input,
    'previous',(select replace(attempt_id::text,'-','') from attempts where run_id=x.run_id and attempt_id<>a
      order by base_revision desc,epoch desc limit 1),
    'budget_ms',floor(extract(epoch from lim-t)*1000),'effect',s.effect_id,'number',s.calls,'deadline',floor(extract(epoch from lim)*1000),'reconcile',s.original is not null);
 end loop;
 end loop;
 return null;
end$$;

create or replace function activate(r uuid,o jsonb,a uuid) returns void language plpgsql as $$
declare cmd jsonb:=o->'command'; k text:=cmd->>'step_id'; d jsonb; n bigint;
begin
 if compose(r,o,a) then return; end if;
 if o?'command' then
  if k is distinct from ('s'||(select count(*)+1 from steps where run_id=r and step_id<>'' and original is null)) then raise exception 'invalid path'; end if;
  perform emit(r,cmd||jsonb_build_object('event','CommandRecorded'),a);
  select revision into n from runs where run_id=r;
  if cmd->>'kind'='sleep' then
   if (cmd->>'duration_ms')::bigint<0 then raise exception 'invalid timer'; end if;
   insert into steps(run_id,step_id,position,state) values(r,k,n,'WAITING');
   insert into timers(run_id,step_id,due_at) values(r,k,clock_timestamp()+(cmd->>'duration_ms')::bigint*interval '1 millisecond');
   perform pg_notify('queuecumber_ready','');
  else
   select definition into strict d from catalog where name=cmd->>'handler' and definition->>'kind'='activity';
   insert into steps(run_id,step_id,handler,input,position,effect_id,policy)
    values(r,k,cmd->>'handler',cmd->'input',n,r::text||'/'||k,d);
   perform enqueue(r,k);
  end if;
  update runs set status='WAITING' where run_id=r;
 elsif o?'divergence' then
  perform emit(r,jsonb_build_object('event','Divergence','details',o->'divergence'),a);
  update runs set status='NON_DETERMINISTIC' where run_id=r;
 else raise exception 'invalid activation'; end if;
end$$;

create or replace function activity_result(r uuid,k text,o jsonb,a uuid) returns void language plpgsql as $$
declare s steps; p jsonb; check_name text; ms bigint; cap bigint; i int;
 uncertain boolean:=o?'unknown'; retryable boolean:=coalesce((o->>'retryable')::boolean,false);
 cancelling boolean; pause_until timestamptz; mode_name text;
begin
 select * into strict s from steps where run_id=r and step_id=k for update;
 select intent is not null or deadline_at<=clock_timestamp() into cancelling from runs where run_id=r;
 cancelling:=coalesce(cancelling,false);
 if s.original is not null then
  k:=s.original;
  if o->>'failure'='EFFECT_ABSENT' then
   retryable:=true;
  elsif not o?'success' then
   if s.calls<2 and not cancelling then perform enqueue(r,s.step_id,500); return; end if;
   uncertain:=true;
  end if;
  select * into strict s from steps where run_id=r and step_id=k for update;
 end if;
 p:=s.policy->'retry';
 if not cancelling and s.calls<(p->>'max_attempts')::int and
 ((uncertain and (s.policy->>'idempotent')::boolean) or (not uncertain and retryable)) then
  cap:=(p->>'max_delay_ms')::bigint;
  ms:=least(cap,(p->>'initial_delay_ms')::bigint);
  for i in 2..s.calls loop
   exit when ms>=cap;
   ms:=least(cap,ms::numeric*(p->>'multiplier')::numeric)::bigint;
  end loop;
  if p->>'jitter'='full' then ms:=floor(random()*(ms+1)); end if;
  update steps set pending_unknown=uncertain where run_id=r and step_id=k;
  perform enqueue(r,k,ms);
  select due_at into strict pause_until from commands where run_id=r and step_id=k and state='READY';
  perform emit(r,jsonb_build_object('event','RetryScheduled','step_id',k,'delay_ms',ms,'due_at',pause_until),a);
  return;
 end if;
 if uncertain then
  check_name:=s.policy->>'reconcile';
  if check_name is not null and not exists(select from steps where run_id=r and original=k and position=s.calls) and not cancelling then
   insert into steps(run_id,step_id,handler,input,position,effect_id,original)
    values(r,'check/'||k||'/'||s.calls,check_name,s.input,s.calls,s.effect_id,k);
   perform enqueue(r,'check/'||k||'/'||s.calls);
   return;
  end if;
  perform emit(r,jsonb_build_object('event','NeedsReview','step_id',k,'reason','UNKNOWN'),a);
  update steps set state='NEEDS_REVIEW' where run_id=r and step_id=k;
  update runs set status='NEEDS_REVIEW' where run_id=r;
  return;
 end if;
 if not (o?'success' or o?'failure') then raise exception 'missing outcome'; end if;
 update steps set state='DONE',result=o,pending_unknown=false where run_id=r and step_id=k;
 perform emit(r,jsonb_build_object('event',case when o?'success' then 'ActivitySucceeded' else 'ActivityFailed' end,
    'step_id',k,'value',coalesce(o->'success',o->'failure')),a);
 if cancelling then
  perform close_run(r,case when (select intent from runs where run_id=r)='CANCELLED'
   then '{"cancel":true}'::jsonb else '{"timeout":true}'::jsonb end);
 elsif exists(select from compensations where run_id=r and step_id=k and state='ACTIVE') then
  update compensations set state=case when o?'success' then 'DONE' else 'FAILED' end
   where run_id=r and step_id=k returning mode into mode_name;
  if o?'failure' and mode_name='STOP' then
   update runs set status='NEEDS_REVIEW',stopped=true where run_id=r;
   perform emit(r,jsonb_build_object('event','CompensationStopped','step_id',k));
  else perform unwind(r); end if;
 else
  update runs set status='RUNNING',required_revision=revision where run_id=r;
  perform enqueue(r,'');
 end if;
end$$;

create or replace function finish(j jsonb,lost boolean default false) returns jsonb language plpgsql as $$
declare tok jsonb:=j->'token'; r uuid:=(tok->>'run_id')::uuid; k text:=tok->>'step_id';
 x runs; s steps; c commands; a attempts; o jsonb:=j->'out'; reply jsonb;
 stale jsonb:='{"status":"STALE"}'; answer text:='COMMITTED'; expired boolean;
begin
 select * into x from runs where run_id=r for update;
 select * into s from steps where run_id=r and step_id=k for update;
 select * into c from commands where command_id=(tok->>'command_id')::uuid and run_id=r and step_id=k for update;
 select * into a from attempts where attempt_id=(tok->>'attempt_id')::uuid and token=tok and session_id=(j->>'session')::uuid for update;
 if not found then return stale; end if;
 if a.ack is not null then
  if a.message=j then return a.ack||'{"status":"DUPLICATE"}'::jsonb; end if;
  insert into conflicts(attempt_id) values(a.attempt_id);
  return '{"status":"CONFLICT"}';
 end if;
 expired:=clock_timestamp()>=least(a.lease_until,a.attempt_deadline);
 if a.state<>'RUNNING' or s.epoch<>a.epoch or c.state<>'CLAIMED' or expired<>lost or x.closed_at is not null then return stale; end if;
 update attempts set state=case when lost then 'LOST' else 'DONE' end where attempt_id=a.attempt_id;
 update commands set state=case when lost then 'LOST' else 'DONE' end where command_id=c.command_id;
 update steps set state='DONE' where run_id=r and step_id=k;
 if o='{"not_sent":true}'::jsonb and not lost and k<>'' and x.intent is null then
  -- Only the local supervisor can prove that no IPC write was attempted.
  update steps set calls=calls-1 where run_id=r and step_id=k;
  perform enqueue(r,k);
 elsif k<>'' then
  perform activity_result(r,k,o,a.attempt_id);
 elsif lost or x.revision<>a.base_revision or (j->>'base')::bigint is distinct from a.base_revision then
  answer:='REVISION_CONFLICT';
  perform enqueue(r,'');
 else perform activate(r,o,a.attempt_id); end if;
 select jsonb_build_object('status',answer,'revision',revision) into reply from runs where run_id=r;
 if not lost then update attempts set message=j,ack=reply where attempt_id=a.attempt_id; end if;
 return reply;
end$$;

create or replace function tick() returns void language plpgsql as $$
declare a attempts; t timers;
begin
 perform workflow_tick();
 for a in select * from attempts where state='RUNNING' and lease_until<=clock_timestamp() order by run_id limit 16 loop
  perform from runs where run_id=a.run_id for update skip locked;
  if found then perform finish(jsonb_build_object('session',a.session_id,'token',a.token,'out','{"unknown":"LOST"}'::jsonb),true); end if;
 end loop;
 for t in select * from timers where state='ARMED' and due_at<=clock_timestamp() order by run_id limit 16 loop
  perform from runs where run_id=t.run_id and status='WAITING' for update skip locked;
  if not found then continue; end if;
  perform from steps where run_id=t.run_id and step_id=t.step_id and state='WAITING' for update skip locked;
  if not found then continue; end if;
  update timers set state='FIRED' where run_id=t.run_id and step_id=t.step_id and generation=t.generation and state='ARMED' and due_at<=clock_timestamp();
  if found then
   update steps set state='DONE' where run_id=t.run_id and step_id=t.step_id;
   perform emit(t.run_id,jsonb_build_object('event',case when exists(
    select from history where run_id=t.run_id and data->>'step_id'=t.step_id and data->>'kind'='wait_signal')
    then 'SignalTimedOut' else 'TimerFired' end,'step_id',t.step_id));
   perform enqueue(t.run_id,'');
  end if;
 end loop;
end$$;

create or replace function apply(op text,j jsonb) returns jsonb language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare sid uuid:=(j->>'session')::uuid; r uuid:=(j->>'run')::uuid; x runs; k text:=j->>'step'; d uuid:=(j->>'decision')::uuid;
 t timestamptz; prev audit;
begin
 if (select version from schema_version) is distinct from 1 then raise exception 'unsupported schema'; end if;
 case op
 when 'start' then return start_work(j);
 when 'signal','rerun','resume' then
  select * into strict x from runs where run_id=r and namespace=j->>'namespace' and tenant=j->>'tenant' for update;
  if op='signal' then return receive_signal(x,j); end if;
  if not pg_has_role(current_user,'qc','member') then raise exception 'permission denied'; end if;
  if op='rerun' then return rerun(x,j); end if;
  if not x.stopped or x.intent is not null or x.revision is distinct from (j->>'revision')::bigint or coalesce(trim(j->>'reason'),'')='' then raise exception 'invalid resume'; end if;
  update compensations set state='PENDING' where run_id=r and step_id=k and mode='STOP' and state='FAILED';
  if not found then raise exception 'invalid compensation'; end if;
  insert into audit(decision,run_id,step_id,actor,reason,request) values(d,r,k,current_user,j->>'reason',j);
  perform emit(r,jsonb_build_object('event','CompensationResumed','step_id',k,'decision',d));
  perform unwind(r);
 when 'permit' then return permit(j);
 when 'claim' then return claim(j);
 when 'finish' then return finish(j);
 when 'tick' then perform schedule_tick(clock_timestamp()); perform tick();
 when 'schedule' then
  if j->>'namespace' is distinct from j->'definition'->>'namespace' or j->>'tenant' is distinct from j->'definition'->>'tenant'
    or j->>'name' is distinct from j->'definition'->>'name' then raise exception 'schedule scope'; end if;
  perform install_schedule(j->'definition',null);
 when 'pause_schedule' then perform pause_schedule(j);
 when 'register' then
  insert into worker_sessions(id,node,build,handlers,active,expires_at,queue)
  values(sid,j->>'node',j->>'build',(select jsonb_agg(name) from catalog),coalesce((j->>'active')::boolean,true),clock_timestamp()+interval '20 seconds',coalesce(j->>'queue','default'));
 when 'pulse' then
  update worker_sessions set expires_at=clock_timestamp()+interval '20 seconds' where id=sid;
  return to_jsonb(found);
 when 'cancel_requested' then
  return to_jsonb(exists(select from attempts a join runs y using(run_id)
   where a.attempt_id=(j->'token'->>'attempt_id')::uuid and a.token=j->'token' and a.session_id=sid
     and a.state='RUNNING' and y.intent='CANCELLED'));
 when 'renew' then
  perform from attempts where attempt_id=(j->'token'->>'attempt_id')::uuid and token=j->'token' and session_id=sid for update;
  update attempts set lease_until=least(clock_timestamp()+interval '30 seconds',attempt_deadline)
   where attempt_id=(j->'token'->>'attempt_id')::uuid and token=j->'token' and session_id=sid and state='RUNNING' and lease_until>clock_timestamp() and attempt_deadline>clock_timestamp();
  return to_jsonb(found);
 when 'delay' then
  select least((select min(next_at) from schedules where not paused),(select min(queue_deadline) from runs where started_at is null and closed_at is null),(select min(deadline_at) from runs where closed_at is null and intent is null),(select min(due_at) from timers where state='ARMED'),
   (select min(lease_until) from attempts where state='RUNNING'),
   (select min(greatest(q.due_at,q.retry_at)) from commands q join runs y using(run_id)
    join worker_sessions u on u.id=sid and u.active and u.queue=q.queue
    where q.state='READY' and q.pool in (select jsonb_array_elements_text(j->'free')) and blocked(y) is null)) into t;
  if t is null or not isfinite(t) then return to_jsonb(5000); end if;
  return to_jsonb(greatest(1,least(5000,ceil(extract(epoch from (t-clock_timestamp()))*1000)))::int);
 when 'resolve' then
  if not pg_has_role(current_user,'qc','member') or coalesce(trim(j->>'reason'),'')='' or not j?'value' then raise exception 'invalid decision'; end if;
  select * into strict x from runs where run_id=r and namespace=j->>'namespace' and tenant=j->>'tenant' for update;
  select * into prev from audit where decision=d;
  if found then
   if prev.request<>j then raise exception 'decision conflict'; end if;
   return 'true';
  end if;
  if x.status<>'NEEDS_REVIEW' or x.revision is distinct from (j->>'revision')::bigint or not exists
    (select from steps where run_id=r and step_id=k and state='NEEDS_REVIEW') then raise exception 'stale decision'; end if;
  insert into audit(decision,run_id,step_id,actor,reason,request) values(d,r,k,current_user,j->>'reason',j);
  perform emit(r,jsonb_build_object('event','Resolved','step_id',k,'decision',d));
  perform activity_result(r,k,jsonb_build_object('success',j->'value'),null);
 when 'cancel' then
  select * into strict x from runs where run_id=r and (not j?'namespace' or namespace=j->>'namespace' and tenant=j->>'tenant') for update;
  if x.closed_at is not null then return 'false'; end if;
  perform stop_run(r,'CANCELLED');
 else raise exception 'unknown operation'; end case;
 return 'true';
end$$;

create or replace function runtime(op text,j jsonb) returns jsonb language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare
 sid uuid:=(j->>'session')::uuid;
 g deployments;
 u worker_sessions;
 prior activations;
 caps jsonb:=j->'slots';
 compatible jsonb; route record;
 expected bigint:=(j->>'generation')::bigint;
begin
 if op='activate' then
  select * into strict g from deployments where namespace='cloud' and worker_group=j->>'group' for update;
  if coalesce(j->>'key','')='' then raise exception 'request key required'; end if;
  select * into prior from activations where worker_group=g.worker_group and request_key=j->>'key';
  if found then
   if prior.request<>j then raise exception 'activation conflict'; end if;
   return to_jsonb(prior.generation);
  end if;
  if g.generation is distinct from expected then raise exception 'stale generation'; end if;
  select jsonb_object_agg(name,registration_id) into compatible from catalog;
  for route in select distinct queue,pool from routes order by queue,pool loop
   perform from worker_sessions w where w.build=j->>'build' and w.ready and w.active
    and w.mode='SERVING' and w.expires_at>clock_timestamp() and w.manifest=compatible
    and w.queue=route.queue and (w.slots->>route.pool)::int>0 for share;
   if not found then raise exception 'no ready compatible capacity'; end if;
  end loop;
  update deployments set generation=g.generation+1,build=j->>'build'
   where namespace=g.namespace and worker_group=g.worker_group;
  perform activate_schedules(j->>'build');
  insert into activations values(g.worker_group,j->>'key',j,g.generation+1);
  if g.build<>j->>'build' then
   update worker_sessions set active=false,ready=false,mode='DRAINING',drain_generation=g.generation+1
    where build=g.build and mode='SERVING';
  end if;
  perform pg_notify('queuecumber_ready','deployment');
  return to_jsonb(g.generation+1);
 end if;
 select * into strict g from deployments where namespace='cloud' and worker_group='cloud' for share;
 if op='register' then
  perform apply('register',j);
  update worker_sessions set manifest=(select jsonb_object_agg(name,registration_id) from catalog)
   where id=sid;
 end if;
 select * into strict u from worker_sessions where id=sid for update;
 if op='drain' then
  if u.mode<>'SERVING' and u.drain_generation=expected then return to_jsonb(u.mode); end if;
  if expected is distinct from g.generation then raise exception 'stale generation'; end if;
  update worker_sessions set active=false,ready=false,mode='DRAINING',drain_generation=expected
   where id=sid and mode='SERVING';
  perform pg_notify('queuecumber_ready','drain');
  return to_jsonb((select mode from worker_sessions where id=sid));
 elsif op='drained' then
  if u.mode='SERVING' or exists(select from attempts where session_id=sid and state='RUNNING') then
    raise exception 'session still busy'; end if;
  update worker_sessions set mode='DRAINED',active=false,ready=false,slots='{}' where id=sid;
  return 'true';
 elsif op in ('pulse','register') then
  if u.mode='DRAINED' then raise exception 'retired session'; end if;
  update worker_sessions set slots=caps,ready=(u.mode='SERVING' and (j->>'ready')::boolean is true),
   expires_at=clock_timestamp()+interval '20 seconds'
   where id=sid;
  return jsonb_build_object('mode',u.mode,'generation',g.generation,'admit',u.active and u.build=g.build and u.mode='SERVING');
 end if;
 raise exception 'unknown runtime command';
end$$;

create or replace function pin_command() returns trigger language plpgsql as $$
begin
 if new.data->>'event'='CommandRecorded' and new.data?'handler' then
  select registration_id into strict new.registration from catalog where name=new.data->>'handler';
 end if;
 return new;
end$$;

create or replace trigger pin_registration before insert on history for each row execute function pin_command();

create or replace function pin_run() returns trigger language plpgsql as $$
declare d jsonb;
begin
 select definition into strict d from catalog where name=new.workflow;
 new.registration:=d->>'registration';
 new.workflow_ms:=(d->>'workflow_ms')::bigint;
 if d?'queue_ms' then new.queue_deadline:=new.eligible_at+(d->>'queue_ms')::bigint*interval '1 ms'; end if;
 return new;
end$$;

create or replace trigger pin_registration before insert on runs for each row execute function pin_run();

create or replace function answer(r uuid,k text,v jsonb) returns void language plpgsql as $$
declare typ text; name text; sid text;
begin
 select h.data->>'kind' into strict typ from steps s join history h on h.run_id=s.run_id and h.seq=s.position
 where s.run_id=r and s.step_id=k;
 name:=case typ when 'read_clock' then 'ClockRead' when 'start_child' then 'ChildStarted'
 when 'wait_signal' then 'SignalConsumed' when 'gather' then 'GatherCompleted'
 when 'wait_child' then 'ChildResult' when 'compensate' then 'Compensated' end;
 if typ='wait_signal' then select signal_id into strict sid from signals where run_id=r and consumed=k; end if;
 update steps set state='DONE',result=v where run_id=r and step_id=k and state='WAITING';
 if not found then return; end if;
 perform emit(r,jsonb_build_object('event',name,'step_id',k,'value',v,'signal_id',sid));
 perform enqueue(r,'');
end$$;

create or replace function launch_child(r uuid,k text,b jsonb,i int,held boolean) returns uuid language plpgsql as $$
declare x runs; id uuid:=gen_random_uuid(); origin uuid;
begin
 select * into strict x from runs where run_id=r;
 select source into origin from rerun_positions where target=r and ordinal=i;
 begin
  perform submit(jsonb_build_object('namespace',x.namespace,'tenant',x.tenant,'run',id,'key',id,
  'workflow',b->'handler','registration',b->'registration','input',b->'input'));
 exception when sqlstate 'QC409' then
  -- Keep the rejected position in collect without dispatching user code.
  insert into runs(run_id,namespace,tenant,workflow,workflow_id,input,status,result,closed_at)
   values(id,x.namespace,x.tenant,b->>'handler',id::text,b->'input','FAILED','"RESOURCE_CONFLICT"',clock_timestamp());
  perform emit(id,jsonb_build_object('event','WorkflowStarted','input',b->'input'));
  perform emit(id,'{"event":"WorkflowFailed","value":"RESOURCE_CONFLICT"}');
 end;
 update runs set source_run=origin where run_id=id;
 insert into children(parent,path,group_step,ordinal,child,in_window) values(r,b->>'step_id',k,i,id,not held);
 if held then update commands set due_at='infinity' where run_id=id; end if;
 return id;
end$$;

create or replace function close_run(r uuid,o jsonb) returns void language plpgsql as $$
declare st text:=case when o?'success' then 'SUCCEEDED' when o?'cancel' then 'CANCELLED'
 when o?'timeout' then 'TIMED_OUT' else 'FAILED' end;
begin
 if exists(select from children where parent=r and outcome is null) then
  update runs set closing=o,status=case when intent is null then 'WAITING' else 'CANCELLING' end where run_id=r;
  return;
 end if;
 update runs set status=st,result=coalesce(o->'success',o->'failure'),closing=null,closed_at=clock_timestamp()
 where run_id=r and closed_at is null;
 if not found then return; end if;
 update compensations set state='DISMISSED' where run_id=r and state='PENDING';
 perform emit(r,jsonb_build_object('event',case st when 'SUCCEEDED' then 'WorkflowSucceeded'
 when 'FAILED' then 'WorkflowFailed' when 'CANCELLED' then 'Cancelled' else 'TimedOut' end,
 'value',coalesce(o->'success',o->'failure')));
 perform pg_notify('queuecumber_ready','closed');
end$$;

create or replace function deliver(r uuid) returns void language plpgsql as $$
declare x runs; link children; k text; v jsonb; cmd jsonb;
begin
 select * into strict x from runs where run_id=r for update;
 if x.closed_at is not null then return; end if;
 for link in update children c set outcome=jsonb_build_object('run_id',z.run_id,'status',z.status,'value',z.result)
 from runs z where c.parent=r and c.child=z.run_id and c.outcome is null and z.closed_at is not null returning c.* loop
  perform emit(r,jsonb_build_object('event',case when link.outcome->>'status'='SUCCEEDED' then 'ChildSucceeded' else 'ChildFailed' end,'step_id',link.path,'child',link.child,'value',link.outcome->'value','status',link.outcome->'status'));
  if x.intent is null and link.in_window then
   with released as (update commands set due_at=clock_timestamp() where command_id=(
    select q.command_id from children c join commands q on q.run_id=c.child
    where c.parent=r and c.group_step=link.group_step and q.due_at='infinity' and q.state='READY'
    order by c.ordinal limit 1) returning run_id)
   update children set in_window=true where child in (select run_id from released);
  end if;
 end loop;
 if x.closing is not null then
  if not exists(select from children where parent=r and outcome is null) and not exists(select from compensations where run_id=r and state in ('ACTIVE','PENDING')) then perform close_run(r,x.closing); end if;
  return;
 end if;
 select s.step_id,h.data into k,cmd from steps s join history h on h.run_id=s.run_id and h.seq=s.position
 where s.run_id=r and s.state='WAITING' and h.data->>'kind' in ('gather','wait_child');
 if not found then return; end if;
 if cmd->>'kind'='gather' then
  select jsonb_agg(outcome order by ordinal) into v from children where parent=r and group_step=k having bool_and(outcome is not null);
 else
  select outcome into v from children where parent=r and path=cmd->>'start';
 end if;
 if v is not null then perform answer(r,k,v); end if;
end$$;

create or replace function consume_signal(r uuid,k text,typ text) returns boolean language plpgsql as $$
declare v jsonb;
begin
 update signals set consumed=k where run_id=r and signal_id=(select signal_id from signals
 where run_id=r and schema_id=typ and consumed is null order by seq limit 1) returning payload into v;
 if not found then return false; end if;
 update timers set state='CANCELLED' where run_id=r and step_id=k and state='ARMED';
 perform answer(r,k,v);
 return true;
end$$;

create or replace function receive_signal(x runs,j jsonb) returns jsonb language plpgsql as $$
declare prior signals; k text; typ text:=j->>'schema'; r uuid:=x.run_id;
begin
 select * into prior from signals where run_id=r and signal_id=j->>'id';
 if found then
  if prior.payload is distinct from j->'value' or prior.schema_id is distinct from typ then raise exception 'signal conflict'; end if;
  return to_jsonb(prior.seq);
 end if;
 if x.closed_at is not null or x.intent is not null or coalesce(j->>'id','')='' or not exists(
 select from catalog where name=x.workflow and definition->'signals' ? typ) then raise exception 'invalid signal'; end if;
 perform emit(r,jsonb_build_object('event','SignalReceived','id',j->'id','schema',typ,'value',j->'value'));
 insert into signals(run_id,signal_id,schema_id,payload,seq) values(r,j->>'id',typ,j->'value',x.revision+1);
 select s.step_id into k from steps s join history h on h.run_id=s.run_id and h.seq=s.position
 where s.run_id=r and s.state='WAITING' and h.data->>'kind'='wait_signal' and h.data->>'schema'=typ;
 if found then perform consume_signal(r,k,typ); end if;
 return to_jsonb(x.revision+1);
end$$;

create or replace function unwind(r uuid) returns void language plpgsql as $$
declare k text; x runs;
begin
 select * into strict x from runs where run_id=r;
 select c.step_id into k from compensations c join steps s using(run_id,step_id)
 where c.run_id=r and c.state='PENDING' order by s.position desc limit 1;
 if found then
  update compensations set state='ACTIVE' where run_id=r and step_id=k;
  update runs set status='WAITING',stopped=false where run_id=r;
  perform enqueue(r,k);
 elsif x.compensation_step is not null then
  update runs set compensation_step=null where run_id=r;
  perform answer(r,x.compensation_step,'null');
 else perform close_run(r,x.closing);
 end if;
end$$;

create or replace function compose(r uuid,o jsonb,a uuid) returns boolean language plpgsql as $$
declare cmd jsonb; k text; n bigint; i int:=0; b jsonb; child_id uuid; typ text;
begin
 for cmd in select value from jsonb_array_elements(o->'deferred') loop
  k:=cmd->>'step_id';
  if cmd->>'kind'<>'defer_compensation' or k is distinct from next_path(r) then raise exception 'invalid defer'; end if;
  perform emit(r,cmd||'{"event":"CommandRecorded"}',a);
  insert into steps(run_id,step_id,handler,input,position,effect_id,policy,state)
  select r,k,c.name,cmd->'input',x.revision,r::text||'/'||k,c.definition,'WAITING'
  from runs x,catalog c where x.run_id=r and c.name=cmd->>'handler' and c.registration_id=cmd->>'registration' and c.definition->>'kind'='activity';
  insert into compensations(run_id,step_id,mode) values(r,k,cmd->>'on_failure');
 end loop;
 if o?'success' or o?'failure' then
  if o?'failure' and exists(select from compensations where run_id=r and state='PENDING') then
   update runs set closing=o-'deferred' where run_id=r;
   perform unwind(r);
  else perform close_run(r,o-'deferred'); end if;
  return true;
 end if;
 cmd:=o->'command'; typ:=cmd->>'kind';
 if typ is null or typ='sleep' then return false; end if;
 k:=cmd->>'step_id';
 if k is distinct from next_path(r) then raise exception 'invalid command path'; end if;
 perform emit(r,cmd||'{"event":"CommandRecorded"}',a);
 update runs set status='WAITING' where run_id=r returning revision into n;
 insert into steps(run_id,step_id,position,state) values(r,k,n,'WAITING');
 case typ
 when 'read_clock' then perform answer(r,k,to_jsonb(floor(extract(epoch from clock_timestamp())*1000)));
 when 'start_child' then
  child_id:=launch_child(r,k,cmd,0,false);
  perform answer(r,k,to_jsonb(child_id));
 when 'gather' then
  for b in select value from jsonb_array_elements(cmd->'branches') loop
   perform launch_child(r,k,b,i,i>=(cmd->>'concurrency')::int);
   i:=i+1;
  end loop;
 when 'wait_child' then perform deliver(r);
 when 'wait_signal' then
  if not exists(select from runs x join catalog c on x.workflow=c.name where x.run_id=r and c.definition->'signals' ? (cmd->>'schema')) then raise exception 'undeclared signal'; end if;
  if not consume_signal(r,k,cmd->>'schema') and cmd->>'timeout_ms' is not null then
   insert into timers(run_id,step_id,due_at) values(r,k,clock_timestamp()+(cmd->>'timeout_ms')::bigint*interval '1 ms');
   perform pg_notify('queuecumber_ready','timer');
  end if;
 when 'compensate' then update runs set compensation_step=k where run_id=r; perform unwind(r);
 else raise exception 'unknown workflow command';
 end case;
 return true;
end$$;

create or replace function next_path(r uuid) returns text language sql as $$
 select 's'||(count(*)+1) from steps where run_id=r and step_id<>'' and original is null
$$;

create or replace function stop_run(r uuid,why text) returns void language plpgsql as $$
declare x runs; z uuid; k text; outcome jsonb:=case when why='CANCELLED' then '{"cancel":true}' else '{"timeout":true}' end;
begin
 select * into strict x from runs where run_id=r for update;
 if x.closed_at is not null or x.intent is not null then return; end if;
 update runs set intent=why where run_id=r;
 for z in select c.child from children c join runs y on y.run_id=c.child
  where c.parent=r and y.started_at is null and y.closed_at is null order by c.ordinal for update of y loop
  update commands set state='CANCELLED' where run_id=z and state='READY';
  update steps set state='CANCELLED' where run_id=z;
  perform close_run(z,'{"cancel":true}');
 end loop;
 if x.status='NEEDS_REVIEW' then return; end if;
 if exists(select from attempts where run_id=r and step_id<>'' and state='RUNNING') then
  update runs set status='CANCELLING' where run_id=r;
  return;
 end if;
 update timers set state='CANCELLED' where run_id=r and state='ARMED';
 update attempts set state='LOST' where run_id=r and state='RUNNING';
 update commands set state='CANCELLED' where run_id=r and state in ('READY','CLAIMED');
 select coalesce(original,step_id) into k from steps where run_id=r and (original is not null or pending_unknown) and state in ('READY','RETRY_WAIT');
 update steps set state='CANCELLED' where run_id=r and state<>'DONE';
 if k is not null then
  perform activity_result(r,k,'{"unknown":"CANCELLED"}',null);
 else
  perform close_run(r,outcome);
  perform deliver(r);
 end if;
end$$;

create or replace function workflow_tick() returns void language plpgsql as $$
declare r uuid;
begin
 for r in select run_id from runs where closed_at is null and intent is null
  and (deadline_at<=statement_timestamp() or (started_at is null and queue_deadline<=statement_timestamp()))
  order by run_id limit 32 for update skip locked loop
  perform stop_run(r,'TIMED_OUT');
 end loop;
 for r in select x.run_id from runs x where x.closed_at is null and exists(
  select from children c join runs y on y.run_id=c.child where c.parent=x.run_id and c.outcome is null and y.closed_at is not null)
  order by x.run_id limit 32 for update skip locked loop
  perform deliver(r);
 end loop;
end$$;

create or replace function start_work(j jsonb) returns jsonb language plpgsql as $$
declare prior request_keys; x runs; w text:=j->>'workflow'; ns text:=j->>'namespace'; project text:=j->>'tenant';
 id jsonb; ttl bigint:=(j->>'ttl_ms')::bigint;
begin
 if coalesce(j->>'key','')='' or ttl<=0 then raise exception 'invalid request key'; end if;
 perform pg_advisory_xact_lock(hashtextextended(jsonb_build_array(ns,project,w,j->'key')::text,1));
 select * into prior from request_keys where namespace=ns and tenant=project and workflow=w and key=j->>'key' for update;
 if found then
  if prior.expires_at>clock_timestamp() then
   if prior.request<>j-'run' then raise exception 'key conflict'; end if;
   return to_jsonb(prior.run_id);
  end if;
  delete from request_keys where namespace=ns and tenant=project and workflow=w and key=j->>'key';
 end if;
 if j?'dedup' then
  if not exists(select from catalog where name=w and registration_id=j->>'registration' and definition?'key_version') then raise exception 'invalid deduplication'; end if;
  perform pg_advisory_xact_lock(hashtextextended(jsonb_build_array(ns,project,w,j->'dedup')::text,2));
  select * into x from runs where namespace=ns and tenant=project and workflow=w and active_key=j->'dedup' and closed_at is null for update;
  if found then
   if x.input is distinct from j->'input' or x.registration<>j->>'registration' or
     (j->>'workflow_id' is not null and x.workflow_id<>j->>'workflow_id') then raise exception 'deduplication conflict'; end if;
   insert into request_keys(namespace,tenant,workflow,key,request,run_id) values(ns,project,w,j->>'key',j-'run',x.run_id);
   id:=to_jsonb(x.run_id);
  end if;
 end if;
 if id is null then
  id:=submit(j);
  if j?'dedup' then update runs set active_key=j->'dedup' where run_id=(j->>'run')::uuid; end if;
 end if;
 if ttl is not null then update request_keys set expires_at=clock_timestamp()+ttl*interval '1 ms'
  where namespace=ns and tenant=project and workflow=w and key=j->>'key'; end if;
 return id;
end$$;

create or replace function rerun(x runs,j jsonb) returns jsonb language plpgsql as $$
declare prev reruns; z uuid; id uuid:=gen_random_uuid(); data jsonb:=x.input; positions uuid[]; i int:=0;
begin
 if coalesce(j->>'key','')='' or coalesce(trim(j->>'reason'),'')='' then raise exception 'key and reason required'; end if;
 select * into prev from reruns where source=x.run_id and request_key=j->>'key';
 if found then
  if prev.request<>j then raise exception 'rerun conflict'; end if;
  return to_jsonb(prev.target);
 end if;
 if x.closed_at is null or exists(select from compensations where run_id=x.run_id and state not in ('DONE','DISMISSED')) then raise exception 'open or unsafe source'; end if;
 if (j->>'failed_only')::boolean then
  select array_agg(c.child order by c.ordinal),jsonb_agg(y.input order by c.ordinal) into positions,data
  from children c join runs y on c.child=y.run_id where parent=x.run_id and y.status in ('FAILED','TIMED_OUT');
  if positions is null or x.input is distinct from (select jsonb_agg(y.input order by c.ordinal)
    from children c join runs y on c.child=y.run_id where parent=x.run_id) then raise exception 'no matching failed group'; end if;
 else
  if x.status not in ('FAILED','TIMED_OUT') or exists(select from children where parent=x.run_id) then raise exception 'not a failed position'; end if;
  positions:=array[x.run_id];
 end if;
 foreach z in array positions loop
  perform from runs where run_id=z and namespace=x.namespace and tenant=x.tenant and closed_at is not null for update;
  if not found or exists(select from compensations where run_id=z and state not in ('DONE','DISMISSED'))
   or exists(select from steps where run_id=z and state='NEEDS_REVIEW')
   or exists(select from rerun_positions p join runs y on y.run_id=p.target where p.source=z and y.closed_at is null)
  then raise exception 'unsafe or active rerun'; end if;
 end loop;
 perform submit(jsonb_build_object('namespace',x.namespace,'tenant',x.tenant,'run',id,'key',id,
 'workflow',x.workflow,'registration',x.registration,'input',data,'workflow_id',x.workflow_id));
 update runs set source_run=x.run_id where run_id=id;
 insert into reruns values(x.run_id,j->>'key',j,id);
 foreach z in array positions loop
  insert into rerun_positions values(z,id,i);
  i:=i+1;
 end loop;
 return to_jsonb(id);
end$$;

create or replace function field_key(v jsonb,path jsonb) returns text language plpgsql immutable strict as $$
declare key text;
begin
 key:=v #>> array(select jsonb_array_elements_text(path));
 if coalesce(key,'')='' then raise exception 'missing scheduling key'; end if;
 return key;
end$$;

create or replace function prepare_limits() returns trigger language plpgsql as $$
declare d jsonb;
begin
 select definition into strict d from catalog where name=new.workflow;
 new.version:=d->>'version';
 if new.closed_at is not null then return new; end if;
 if d?'lock_key' then
  new.resource_key:=field_key(new.input,d->'lock_key');
  perform pg_advisory_xact_lock(hashtextextended(jsonb_build_array(new.namespace,new.resource_key)::text,4));
  if d->>'lock_mode'='REJECT' and exists(select from runs where namespace=new.namespace
    and resource_key=new.resource_key and closed_at is null) then raise exception 'resource conflict' using errcode='QC409'; end if;
  new.lock_ticket:=nextval('queuecumber.lock_order');
 end if;
 if d?'concurrency_key' then
  new.quota_name:=d->>'limit_name';
  new.quota_key:=field_key(new.input,d->'concurrency_key');
  insert into quotas values(new.namespace,new.quota_name,new.quota_key,(d->>'concurrency_limit')::int) on conflict do nothing;
  if not exists(select from quotas where namespace=new.namespace and name=new.quota_name and key=new.quota_key
    and capacity=(d->>'concurrency_limit')::int) then raise exception 'quota mismatch'; end if;
 end if;
 return new;
end$$;

create or replace trigger run_limits before insert on runs for each row execute function prepare_limits();

create or replace function release_limits() returns trigger language plpgsql set search_path=queuecumber,pg_catalog as $$
begin
 delete from reservations where run_id=new.run_id;
 perform pg_notify('queuecumber_ready','release');
 return new;
end$$;

create or replace trigger free_limits after update of closed_at on runs for each row
 when (old.closed_at is null and new.closed_at is not null) execute function release_limits();

create or replace view routes as
 select name,registration_id,definition->>'pool' pool,coalesce(definition->>'queue','default') queue,
 definition->>'version' version from catalog;

create or replace function route_command() returns trigger language plpgsql as $$
declare d jsonb; v jsonb;
begin
 select definition,s.input into strict d,v from steps s join catalog on name=s.handler
 where s.run_id=new.run_id and s.step_id=new.step_id;
 new.pool:=d->>'pool';
 new.queue:=coalesce(d->>'queue','default');
 if not exists(select from turns where namespace=new.namespace and queue=new.queue and pool=new.pool) then
  insert into turns(namespace,queue,pool) values(new.namespace,new.queue,new.pool) on conflict do nothing;
 end if;
 new.registration:=d->>'registration';
 new.priority:=case d->>'priority' when 'high' then 2 when 'low' then 0 else 1 end;
 new.fair:=coalesce(field_key(v,d->'fairness_key'),'');
 new.rate_policy:=d->>'rate_policy';
 new.rate_key:=field_key(v,d->'rate_key');
 return new;
end$$;

create or replace trigger command_pool before insert on commands
 for each row execute function route_command();

create or replace function blocked(x runs) returns text language plpgsql stable as $$
begin
 if x.resource_key is not null and exists(select from runs y where y.namespace=x.namespace
  and y.resource_key=x.resource_key and y.lock_ticket<x.lock_ticket and y.closed_at is null) then return 'LOCK'; end if;
 if x.started_at is null and x.quota_name is not null and
  (select count(*) from reservations where namespace=x.namespace and name=x.quota_name and key=x.quota_key)>=
  (select capacity from quotas where namespace=x.namespace and name=x.quota_name and key=x.quota_key) then return 'QUOTA'; end if;
 return null;
end$$;

create or replace view waiting_commands as
 select q.command_id,q.run_id,q.queue,q.pool,s.handler,c.version,
 case when c.name is null then 'UNKNOWN_ROUTE'
 when q.due_at='infinity' then 'WINDOW'
 when q.due_at>statement_timestamp() then 'DELAY'
 when q.retry_at>statement_timestamp() then 'RATE'
 when blocked(x) is not null then blocked(x)
 when not exists(select from worker_sessions u where u.queue=q.queue and u.expires_at>statement_timestamp()
   and u.mode='SERVING' and (u.manifest is null or (u.slots->>q.pool)::int>0)) then 'SLEEPING_POOL'
 when not exists(select from worker_sessions u join deployments g on u.build=g.build
   where g.namespace=q.namespace and u.queue=q.queue and u.active and u.expires_at>statement_timestamp()
   and u.handlers ? s.handler and (u.manifest is null or u.manifest->>s.handler=q.registration)) then 'UNAVAILABLE_BUILD'
 else 'WAITING_SLOT' end reason
 from commands q join runs x using(run_id) join steps s using(run_id,step_id)
 left join routes c on c.name=s.handler and c.registration_id=q.registration and c.queue=q.queue and c.pool=q.pool
 where q.state='READY';

create or replace function spend(ns text,p text,k text) returns bigint language plpgsql as $$
declare cfg rate_policies; b buckets; t timestamptz; credits numeric;
begin
 select * into strict cfg from rate_policies where policy=p;
 insert into buckets values(ns,p,k,cfg.burst,clock_timestamp()) on conflict do nothing;
 select * into strict b from buckets where namespace=ns and policy=p and key=k for update;
 t:=greatest(b.updated,clock_timestamp());
 credits:=least(cfg.burst,b.balance+extract(epoch from t-b.updated)*cfg.rate);
 if credits<1 then return greatest(1,ceil(1000*(1-credits)/cfg.rate)::bigint); end if;
 update buckets set balance=credits-1,updated=t where namespace=ns and policy=p and key=k;
 return 0;
end$$;

create or replace function permit(j jsonb) returns jsonb language plpgsql as $$
declare a attempts; p text:=j->>'policy'; k text:=j->>'key'; id text:=j->>'correlation'; old permits;
 cost boolean; ms bigint;
begin
 if coalesce(id,'') in ('','start') or coalesce(k,'')='' then raise exception 'invalid permit'; end if;
 select * into strict a from attempts where attempt_id=(j->'token'->>'attempt_id')::uuid and token=j->'token'
  and session_id=(j->>'session')::uuid and step_id<>'' for update;
 insert into permit_requests values(a.attempt_id,id,p,k) on conflict do nothing;
 if not exists(select from permit_requests where attempt_id=a.attempt_id and correlation=id and policy=p and key=k)
 then raise exception 'permit conflict';end if;
 select * into old from permits where attempt_id=a.attempt_id and correlation=id;
 if found then
  return '0';
 end if;
 if a.state<>'RUNNING' or least(a.lease_until,a.attempt_deadline)<=clock_timestamp() or exists(select from runs where run_id=a.run_id and intent is not null)
 then return '-1'; end if;
 cost:=not exists(select from permits where attempt_id=a.attempt_id and policy=p and key=k and correlation='start')
  or exists(select from permits where attempt_id=a.attempt_id and policy=p and key=k and not charged);
 if cost then
  ms:=spend(a.token->>'namespace',p,k);
  if clock_timestamp()+ms*interval '1 ms'>=a.attempt_deadline then return '-1'; end if;
  if ms>0 then return to_jsonb(ms); end if;
 end if;
 insert into permits(attempt_id,correlation,policy,key,charged) values(a.attempt_id,id,p,k,cost);
 return '0';
end$$;

create or replace function cron_field(expr text,lo int,hi int) returns jsonb language plpgsql immutable as $$
declare part text; bounds text; a int; b int; stride int; vals int[]:='{}';
begin
 foreach part in array string_to_array(expr,',') loop
  if part !~ '^([*]|[0-9]+(-[0-9]+)?)(/[0-9]+)?$' then raise exception 'invalid cron'; end if;
  bounds:=split_part(part,'/',1);
  stride:=coalesce(nullif(split_part(part,'/',2),'')::int,1);
  if bounds='*' then a:=lo;b:=hi;
  else a:=split_part(bounds,'-',1)::int;
   b:=coalesce(nullif(split_part(bounds,'-',2),'')::int,case when position('/' in part)>0 then hi else a end);
  end if;
  if a<lo or b>hi or a>b or stride<1 then raise exception 'invalid cron range'; end if;
  vals:=vals||array(select generate_series(a,b,stride));
 end loop;
 return to_jsonb(vals);
end$$;

create or replace function cron_spec(expr text) returns jsonb language plpgsql immutable as $$
declare f text[]:=regexp_split_to_array(trim(expr),'[[:space:]]+');
begin
 if cardinality(f)<>5 then raise exception 'expected five cron fields'; end if;
 return jsonb_build_array(cron_field(f[1],0,59),cron_field(f[2],0,23),cron_field(f[3],1,31),
 cron_field(f[4],1,12),cron_field(f[5],0,7),f[3]='*' or f[5]='*');
end$$;

create or replace function cron_time(d jsonb,base timestamptz,direction int) returns timestamptz language plpgsql stable as $$
declare t timestamptz:=date_trunc('minute',base,'UTC'); local_time timestamp; f jsonb:=d->'fields';
 dom boolean; dow boolean; distance int:=0;
begin
 if direction not in (1,-1) or f is null then raise exception 'invalid cron search'; end if;
 if direction=1 and t<base then t:=t+interval '1 minute'; end if;
 -- Enumerate actual UTC minutes. Gaps never match and folds have two distinct instants.
 while distance<8*366*1440 loop
  local_time:=t at time zone (d->>'zone');
  dom:=f->2 @> to_jsonb(extract(day from local_time)::int);
  dow:=f->4 @> to_jsonb(extract(dow from local_time)::int) or f->4 @> to_jsonb(extract(isodow from local_time)::int);
  if not (f->3 @> to_jsonb(extract(month from local_time)::int)) or
   not (case when (f->>5)::boolean then dom and dow else dom or dow end) then
   -- Keep minute resolution near local midnight, including offsets with partial hours.
   if extract(hour from local_time) between 2 and 21 then
    t:=t+direction*interval '1 hour';distance:=distance+60;continue;
   end if;
  elsif f->1 @> to_jsonb(extract(hour from local_time)::int) and f->0 @> to_jsonb(extract(minute from local_time)::int) then return t;
  end if;
  t:=t+direction*interval '1 minute';distance:=distance+1;
 end loop;
 raise exception 'cron has no occurrence';
end$$;

create or replace function install_schedule(d jsonb,b text) returns void language plpgsql as $$
declare kind text:=case when b is null then 'api' else 'code' end; first_at timestamptz:=(d->>'start')::timestamptz;
 ms bigint:=(d->>'interval_ms')::bigint; old schedules;
begin
 if not exists(select from catalog where name=d->>'workflow' and registration_id=d->>'registration' and definition->>'kind'='workflow')
  or not exists(select from pg_timezone_names where name=d->>'zone')
  or d->>'misfire' not in ('SKIP','COALESCE','CATCH_UP') or d->>'overlap' not in ('LATEST','SKIP','PARALLEL')
  or (d->>'catch_up')::int not between 1 and 100 or ms<=0 then raise exception 'invalid schedule'; end if;
 if d->>'cron' is not null then
  if ms is not null then raise exception 'conflicting schedule'; end if;
  d:=d||jsonb_build_object('fields',cron_spec(d->>'cron'));
  first_at:=cron_time(d,coalesce(first_at,clock_timestamp()),1);
 elsif ms is not null then first_at:=coalesce(first_at,clock_timestamp()+ms*interval '1 ms');
 elsif first_at is null then raise exception 'missing time'; end if;
 perform pg_advisory_xact_lock(hashtextextended(d->>'name',5));
 select * into old from schedules where name=d->>'name' for update;
 if found then
  if old.owner<>kind or old.definition->>'namespace'<>d->>'namespace' or old.definition->>'tenant'<>d->>'tenant' then raise exception 'schedule ownership'; end if;
  update schedules set build=b,definition=d,next_at=case when definition=d then next_at else first_at end,
   pending=case when definition=d then pending end where name=old.name;
 else insert into schedules(name,owner,build,definition,next_at) values(d->>'name',kind,b,d,first_at); end if;
 perform pg_notify('queuecumber_ready','schedule');
end$$;

create or replace function publish_schedule(d jsonb,b text) returns void language plpgsql as $$
declare active_build text;
begin
 select build into strict active_build from deployments where namespace=d->>'namespace' and worker_group='cloud' for share;
 insert into schedule_catalog values(b,d->>'name',d) on conflict do nothing;
 if not exists(select from schedule_catalog where build=b and name=d->>'name' and definition=d) then raise exception 'immutable schedule revision'; end if;
 if active_build=b then perform install_schedule(d,b); end if;
end$$;

create or replace function activate_schedules(b text) returns void language plpgsql as $$
declare d jsonb;
begin
 for d in select definition from schedule_catalog where build=b order by name loop perform install_schedule(d,b); end loop;
end$$;

create or replace function pause_schedule(j jsonb) returns void language plpgsql as $$
declare s schedules; ms bigint; t timestamptz:=clock_timestamp();
begin
 select * into strict s from schedules where name=j->>'name' and definition->>'namespace'=j->>'namespace'
 and definition->>'tenant'=j->>'tenant' for update;
 if s.paused=(j->>'paused')::boolean then return; end if;
 if s.paused and s.next_at<=t then
  ms:=(s.definition->>'interval_ms')::bigint;
  if ms is not null then s.next_at:=s.next_at+(1+floor(extract(epoch from t-s.next_at)*1000/ms))*ms*interval '1 ms';
  elsif s.definition?'fields' then s.next_at:=cron_time(s.definition,t+interval '1 microsecond',1);
  else s.next_at:=null; end if;
 end if;
 update schedules set paused=(j->>'paused')::boolean,next_at=s.next_at where name=s.name;
 perform pg_notify('queuecumber_ready','schedule');
end$$;

create or replace function schedule_tick(t timestamptz) returns void language plpgsql as $$
declare s schedules; d jsonb; ms bigint; last_at timestamptz; due timestamptz; slots timestamptz[];
 n bigint; depth int; id uuid; busy boolean; keep int;
begin
 for s in select * from schedules z where not paused and (next_at<=t or pending is not null and not exists(
  select from schedule_slots l join runs r using(run_id) where l.name=z.name and r.closed_at is null))
  order by next_at,name limit 16 for update skip locked loop
  d:=s.definition;slots:='{}';ms:=(d->>'interval_ms')::bigint;
  if s.next_at<=t then
   depth:=case when d->>'misfire'='CATCH_UP' then (d->>'catch_up')::int else 1 end;
   if ms is not null then
    n:=1+floor(extract(epoch from t-s.next_at)*1000/ms);
    last_at:=s.next_at+(n-1)*ms*interval '1 ms';
    s.next_at:=last_at+ms*interval '1 ms';
    keep:=least(n,depth);
    slots:=array(select last_at-i*ms*interval '1 ms' from generate_series(keep-1,0,-1) i);
   elsif d?'fields' then
    n:=0;
    while s.next_at<=t loop
     n:=n+1;last_at:=s.next_at;
     slots:=array_append(slots,last_at);
     if cardinality(slots)>depth then slots:=slots[2:]; end if;
     s.next_at:=cron_time(d,last_at+interval '1 minute',1);
    end loop;
   else n:=1;last_at:=s.next_at;slots:=array[last_at];s.next_at:=null; end if;
   if d->>'misfire'='SKIP' and t-last_at>=interval '1 second' then slots:='{}'; end if;
   if d->>'misfire'='COALESCE' then s.merged:=s.merged+n-1;
   else s.skipped:=s.skipped+n-cardinality(slots); end if;
  end if;
  if s.pending is not null and cardinality(slots)=0 then slots:=array[s.pending]; end if;
  s.pending:=null;
  select exists(select from schedule_slots l join runs r using(run_id) where l.name=s.name and r.closed_at is null) into busy;
  foreach due in array slots loop
   if busy and d->>'overlap'<>'PARALLEL' then
    if d->>'overlap'='LATEST' then s.pending:=due;else s.skipped:=s.skipped+1;end if;
    continue;
   end if;
   if exists(select from schedule_slots where name=s.name and scheduled_at_utc=due) then continue; end if;
   id:=gen_random_uuid();
   begin
    perform submit(jsonb_build_object('run',id,'key',id,'namespace',d->'namespace','tenant',d->'tenant',
     'workflow',d->'workflow','registration',d->'registration','input',d->'input'));
   exception when sqlstate 'QC409' then
    -- A rejected scheduled position must not roll back unrelated schedules.
    s.skipped:=s.skipped+1;
    continue;
   end;
   update runs set queue_deadline=t+(queue_deadline-eligible_at),eligible_at=t where run_id=id and isfinite(queue_deadline);
   update runs set eligible_at=t where run_id=id;
   update commands set due_at=t where run_id=id;
   insert into schedule_slots values(s.name,due,id);
   busy:=true;
  end loop;
  update schedules set next_at=s.next_at,pending=s.pending,merged=s.merged,skipped=s.skipped where name=s.name;
 end loop;
end$$;

create or replace function bump_schedule() returns trigger language plpgsql as $$
begin
 if (old.definition,old.paused) is distinct from (new.definition,new.paused) then new.version:=old.version+1; end if;
 return new;
end$$;

create or replace trigger schedule_version before update on schedules for each row execute function bump_schedule();

create or replace view open_reviews as
 select r.namespace,r.tenant,r.run_id,r.revision,s.step_id,s.handler,s.effect_id,h.attempt_id
 from runs r join steps s using(run_id)
 join lateral (select attempt_id from history where run_id=r.run_id and data->>'event'='NeedsReview'
 and data->>'step_id'=s.step_id order by seq desc limit 1) h on true
 join attempts a on a.run_id=r.run_id and a.attempt_id=h.attempt_id
 join steps src on src.run_id=r.run_id and src.step_id=a.step_id and coalesce(src.original,src.step_id)=s.step_id
 and src.effect_id=s.effect_id
 where r.status='NEEDS_REVIEW' and s.state='NEEDS_REVIEW';

create or replace view run_cards as
 select r.namespace,r.tenant tenant_id,r.workflow,r.version,r.run_id,r.status state,r.revision,
 r.eligible_at created_at,r.eligible_at,r.started_at,r.closed_at,p.parent parent_run_id,r.source_run,
 coalesce((select queue from commands where run_id=r.run_id order by dispatch_no limit 1),'default') queue,
 (select min(due_at) from timers where run_id=r.run_id and state='ARMED') next_wake_at,
 coalesce((select reason from waiting_commands where run_id=r.run_id order by command_id limit 1),
 case when r.status in ('WAITING','NEEDS_REVIEW','NON_DETERMINISTIC') then r.status end) wait_reason,
 coalesce(g.summary,'{}'::jsonb) summary,
 r.status in ('FAILED','TIMED_OUT','NON_DETERMINISTIC') or coalesce(g.summary ?| array['failed','timed_out'],false) has_errors,r.stopped
 from runs r left join children p on p.child=r.run_id
 left join lateral (select jsonb_object_agg(category,n) summary from (
 select case when not c.in_window and y.status='CANCELLED' and y.started_at is null then 'skipped'
 when y.status='QUEUED' then 'pending' when y.status in ('WAITING','RUNNING','CANCELLING') then 'running'
 when y.status in ('NEEDS_REVIEW','NON_DETERMINISTIC') then 'review' else lower(y.status) end category,count(*) n
 from children c join runs y on y.run_id=c.child where c.parent=r.run_id group by 1) counts) g on true;

create or replace function management_event() returns trigger language plpgsql as $$
declare kind_name text:=new.data->>'event';
begin
 perform pg_notify('qc_changes','');
 if kind_name in ('WorkflowFailed','TimedOut','Divergence','NeedsReview','CompensationStopped') then
 insert into outbox(namespace,tenant,destination,kind)
 select r.namespace,r.tenant,d.name,kind_name from runs r join destinations d using(namespace,tenant)
 where r.run_id=new.run_id
 on conflict(namespace,tenant,destination,kind) where state='pending' and attempts=0
 do update set total=outbox.total+1;
 end if;
 return new;
end$$;

create or replace trigger management_event after insert on history for each row execute function management_event();

create or replace function attempt_stop() returns trigger language plpgsql as $$
begin
 if new.state<>'RUNNING' and new.ended_at is null then new.ended_at=clock_timestamp(); end if;
 return new;
end$$;

create or replace trigger attempt_stop before update of state or insert on attempts
 for each row execute function attempt_stop();

create or replace function drain_start() returns trigger language plpgsql as $$
begin
 if new.mode='DRAINING' and old.mode='SERVING' then new.draining_at=clock_timestamp(); end if;
 return new;
end$$;

create or replace trigger drain_start before update of mode on worker_sessions
 for each row execute function drain_start();

create or replace function cleanup(t timestamptz, batch int) returns int language plpgsql
set search_path=queuecumber,pg_catalog as $$
declare policy retention; r uuid; n int:=0;
begin
 if batch is null or batch not between 1 and 500 then raise exception 'invalid cleanup batch'; end if;
 select * into strict policy from retention;
 for r in select x.run_id from runs x where x.purged_at is null and x.closed_at is not null
 and x.closed_at<=t-case when x.status in ('FAILED','TIMED_OUT') then policy.failure else policy.success end
 and not exists(select from children c join runs p on p.run_id=c.parent where c.child=x.run_id and (p.closed_at is null or c.outcome is null))
 and not exists(select from compensations where run_id=x.run_id and state not in ('DONE','DISMISSED'))
 and not exists(select from steps where run_id=x.run_id and state='NEEDS_REVIEW')
 and not exists(select from attempts where run_id=x.run_id and state='RUNNING')
 order by x.closed_at,x.run_id limit batch for update of x skip locked loop
  delete from history where run_id=r;
  delete from graph_nodes where run_id=r;
  update runs set purged_at=t where run_id=r;
  n:=n+1;
 end loop;
 delete from log_buffers where attempt_id in (select l.attempt_id from log_buffers l join attempts a using(attempt_id)
 where a.ended_at<=t-policy.logs or l.expires_at<=t limit batch for update of l skip locked);
 delete from request_keys where ctid in(select ctid from request_keys where expires_at<=t limit batch for update skip locked);
 delete from receipts where ctid in (select k.ctid from receipts k join management_audit m using(command_id)
 where m.at<=t-policy.receipt_ttl limit batch for update of k skip locked);
 delete from management_audit where command_id in (select m.command_id from management_audit m where at<=t-policy.audit_ttl
 and not exists(select from receipts where command_id=m.command_id) limit batch for update skip locked);
 delete from audit where decision in(select a.decision from audit a join runs x using(run_id)
 where a.at<=t-policy.audit_ttl and x.purged_at is not null limit batch for update of a skip locked);
 return n;
end$$;

create or replace function monitoring() returns jsonb language sql set search_path=queuecumber,pg_catalog as $$
 select jsonb_build_object(
 'queue_depth',(select count(*) from commands where state='READY' and due_at<=now()),
 'queue_age_seconds',(select greatest(0,extract(epoch from now()-min(due_at))) from commands where state='READY' and due_at<=now()),
 'dispatch_seconds',(select greatest(0,max(extract(epoch from a.began_at-q.due_at))) from attempts a join commands q using(command_id) where a.began_at>now()-interval '5 minutes'),
 'timer_lag_seconds',(select greatest(0,extract(epoch from now()-min(due_at))) from timers where state='ARMED'),
 'leases',(select count(*) from attempts where state='RUNNING'),
 'expired_leases',(select count(*) from attempts where state='LOST'),
 'retries',(select count(*) from history where data->>'event'='RetryScheduled'),
 'failures',(select count(*) from runs where status in ('FAILED','TIMED_OUT','NON_DETERMINISTIC')),
 'drain_seconds',(select greatest(0,extract(epoch from now()-min(draining_at))) from worker_sessions where mode='DRAINING'),
 'cleanup_lag_seconds',(select greatest(0,extract(epoch from now()-min(closed_at+case when status in ('FAILED','TIMED_OUT') then failure else success end))) from runs cross join retention where purged_at is null and closed_at is not null),
 'log_drops',(select count(*) from log_buffers where incomplete))
$$;

create or replace view execution_graph as
select s.run_id,s.step_id,coalesce(s.handler,h.data->>'kind',s.step_id) label,
 array(select prev.step_id from steps prev where prev.run_id=s.run_id and prev.position<s.position
  and prev.step_id<>'' and prev.original is null order by prev.position desc limit 1) predecessors,
 null::uuid child_run_id,
 (select coalesce(jsonb_agg(jsonb_strip_nulls(jsonb_build_object('kind',kind,'start_at',t0,'end_at',t1)||meta)
  order by t0,kind),'[]') from (
  select 'RUNNING' kind,a.began_at t0,a.ended_at t1,
   jsonb_build_object('attempt_id',a.attempt_id,'worker_session_id',a.session_id,'build_id',a.build,
     'trace_id',a.trace_id,'error_code',a.message->'outcome'->>'failure','outcome',a.state) meta
   from attempts a where a.run_id=s.run_id and a.step_id=s.step_id
  union all
  select case when q.dispatch_no>1 then 'RETRY_WAIT' else 'LIMIT' end,q.queued_at,
   case when q.due_at<=statement_timestamp() then q.due_at end,'{}'::jsonb
   from commands q where q.run_id=s.run_id and q.step_id=s.step_id
   and q.due_at>q.queued_at+interval '1 millisecond'
  union all
  select 'QUEUED',greatest(q.due_at,q.queued_at),coalesce(a.began_at,r.closed_at),'{}'::jsonb
   from commands q left join attempts a using(command_id)
   where q.run_id=s.run_id and q.step_id=s.step_id and q.due_at<=statement_timestamp()
  union all
  select case h.data->>'kind' when 'sleep' then 'TIMER' when 'wait_signal' then 'SIGNAL' else 'CHILD' end,h.at,
   coalesce((select min(at) from history e where e.run_id=s.run_id and e.seq>h.seq and e.data->>'step_id'=s.step_id and
    e.data->>'event' in ('TimerFired','SignalConsumed','SignalTimedOut','GatherCompleted','ChildStarted','ChildResult')),r.closed_at),'{}'::jsonb
   where h.data->>'kind' in ('sleep','wait_signal','wait_child','start_child','gather')
  union all
  select 'REVIEW',e.at,(select min(at) from history f where f.run_id=e.run_id and f.seq>e.seq
    and f.data->>'event'='Resolved' and f.data->>'step_id'=s.step_id),'{}'::jsonb
   from history e where e.run_id=s.run_id and e.data->>'step_id'=s.step_id and e.data->>'event'='NeedsReview'
 ) v where t0 is not null) intervals
from steps s join runs r using(run_id)
left join history h on h.run_id=s.run_id and h.seq=s.position
where s.step_id<>'' and r.purged_at is null and not exists(select from graph_nodes n where n.run_id=s.run_id and n.step_id=s.step_id)
union all
select c.parent,c.path,y.workflow,'{}'::text[],c.child,
 jsonb_build_array(jsonb_strip_nulls(jsonb_build_object('kind','CHILD','start_at',y.eligible_at,'end_at',y.closed_at,'outcome',y.status)))
 from children c join runs y on y.run_id=c.child join runs p on p.run_id=c.parent
 where p.purged_at is null and not exists(select from steps where run_id=c.parent and step_id=c.path)
union all
select run_id,step_id,label,predecessors,child_run_id,intervals from graph_nodes;

create or replace function wake_demand(q text,p text default null)
returns bigint language sql stable set search_path=queuecumber,pg_catalog as $$
 select count(*) from (
 select c.command_id from commands c join runs r using(run_id)
 join steps s using(run_id,step_id)
 join routes rt on rt.name=s.handler and rt.registration_id=c.registration
 where c.state='READY' and c.queue=q and (p is null or c.pool=p)
 and c.due_at<=now() and coalesce(c.retry_at,'-infinity')<=now()
 and r.status in ('QUEUED','RUNNING','WAITING') and blocked(r) is null
 union all select null from timers t join runs r using(run_id) join routes rt on rt.name=r.workflow
 where t.state='ARMED' and t.due_at<=now() and rt.queue=q and (p is null or p='workflow')
 union all select null from schedules s join routes rt on rt.name=s.definition->>'workflow'
 where not s.paused and s.next_at<=now() and rt.queue=q and (p is null or p='workflow')
 union all select null from attempts a join commands c using(command_id)
 where a.state='RUNNING' and least(a.lease_until,a.attempt_deadline)<=now()
 and c.queue=q and (p is null or p=c.pool)
 union all select null from runs r join routes rt on rt.name=r.workflow
 where r.closed_at is null and (r.deadline_at<=now() or (r.started_at is null and r.queue_deadline<=now()))
 and rt.queue=q and (p is null or p='workflow')
 ) work
$$;
""",
        execution_options={"no_parameters": True},
    )
