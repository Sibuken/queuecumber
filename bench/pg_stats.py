# SPDX-FileCopyrightText: Queuecumber contributors

"""Read PostgreSQL lab counters without collecting queries or payloads."""

SNAPSHOT = """
select jsonb_build_object(
    'at', extract(epoch from clock_timestamp()),
    'wal_bytes', pg_current_wal_insert_lsn()-'0/0'::pg_lsn,
    'database', (
        select jsonb_build_object('commit',xact_commit,'rollback',xact_rollback,
            'read',blks_read,'hit',blks_hit,'temp_bytes',temp_bytes,
            'deadlocks',deadlocks,'stats_reset',stats_reset)
        from pg_stat_database where datname=current_database()
    ),
    'functions', (
        select jsonb_object_agg(funcname, jsonb_build_object('calls', calls,
            'self_ms',self_time, 'total_ms',total_time))
        from pg_stat_user_functions where schemaname='queuecumber'
    ),
    'tables', (
        select jsonb_object_agg(relname, jsonb_build_object('scans',seq_scan,
            'scanned',seq_tup_read,'index_reads',idx_tup_fetch,'live',n_live_tup,
            'dead',n_dead_tup, 'autovacuum',autovacuum_count))
        from pg_stat_user_tables where schemaname='queuecumber'
            and relname in ('runs','commands','attempts','steps','history','timers')
    ),
    'active', (
        select jsonb_object_agg(reason,n) from (
            select coalesce(wait_event_type||':'||wait_event,'no_wait') reason,
                count(*) n from pg_stat_activity where datname=current_database()
                and pid<>pg_backend_pid() and state='active' group by 1
        ) activity
    ),
    'ready', (
        select jsonb_object_agg(pool,n) from (
            select pool,count(*) n from queuecumber.commands
            where state='READY' and pool is not null group by pool
        ) commands
    )
)
"""


def _delta(start: int, end: int) -> int:
    if end < start:
        msg = "PostgreSQL counters decreased during a series"
        raise ValueError(msg)
    return end - start


def _calls(snapshot: dict, name: str) -> int:
    return (snapshot["functions"] or {}).get(name, {}).get("calls", 0)


def postgres_table(rows: list[dict]) -> list[str]:
    """Compare complete profile boundaries. Never extrapolate partial captures."""
    if not rows:
        return []
    lines = [
        "### PostgreSQL scheduler work",
        "",
        (
            "Counts include concurrent probes and retries. The last three columns "
            "are normalized by the number of submitted workload runs."
        ),
        "",
        (
            "Series | Finish calls | Claims/run | Block checks/run | "
            "Rows read by sequential scans of runs/run"
        ),
        "---|---:|---:|---:|---:",
    ]
    seen = set()
    for row in rows:
        name, count = row["name"], row["runs"]
        start, end = row["start"], row["end"]
        if name in seen or count <= 0 or end["at"] <= start["at"]:
            msg = f"Invalid PostgreSQL sample for {name}"
            raise ValueError(msg)
        seen.add(name)
        if start["database"]["stats_reset"] != end["database"]["stats_reset"]:
            msg = f"PostgreSQL statistics reset during {name}"
            raise ValueError(msg)
        finish, claim, blocked = (
            _delta(_calls(start, key), _calls(end, key))
            for key in ("finish", "claim", "blocked")
        )
        scanned = _delta(
            start["tables"]["runs"]["scanned"],
            end["tables"]["runs"]["scanned"],
        )
        lines.append(
            f"{name} | {finish} | {claim / count:.2f} | {blocked / count:.2f} | "
            f"{scanned / count:.2f}",
        )
    return ["\n".join(lines)]
