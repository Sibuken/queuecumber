# Keep work moving through a failure

## A worker loses its connection

![A lease expires and the next worker acquires a new epoch](../../assets/flows/failover-en.svg)

The old process might continue calling a provider. PostgreSQL rejects a stale completion after ownership changes. An eligible retry can move to another slot. A write with an unknown outcome may require [reconciliation](../guides/recovery.md). Check the same run ID, attempt IDs and provider receipt before issuing another command.

Rehearse on an isolated journal with two workers. Start a long idempotent read, stop its worker during the activity and leave the other running. Allow for lease expiry and retry delay. Verify one terminal result, inspect both attempts and check that the queue age returns to baseline. Set the retry budget to allow a second attempt.

## The PostgreSQL primary changes

1. Pause producers, relays and workers if the status of acknowledged writes is uncertain. Record in-flight request keys and provider references.
2. Use your [PostgreSQL failover procedure](https://www.postgresql.org/docs/15/warm-standby-failover.html) to isolate the old primary and establish a single writable primary. Queuecumber does not promote replicas.
3. Check both worker paths. `QUEUECUMBER_DSN` can use a transaction pool. `QUEUECUMBER_LISTEN_DSN` needs a persistent session to the same journal. The Rust connections use `NoTls`. Keep them on a protected local path or use a secure tunnel. Reconnect long-lived clients and listeners.
4. Check the target on both paths. Compare its identity with the primary reported by the database operator.

```sql
SELECT current_database(), inet_server_addr(), pg_is_in_recovery(),
       current_setting('transaction_read_only') AS read_only,
       (SELECT version FROM queuecumber.schema_version) AS protocol;
```

Expect `false` for recovery and `off` for read-only. These checks alone cannot prove that all commits survived. If writes may be missing, follow [restore and reconciliation](../guides/restore.md). Otherwise verify worker readiness, complete a harmless test run, then resume producers and watch queue age and [outbox](../backend/outbox.md) delivery.

## Reserve capacity for a lost replica

At 20 attempts per second with an average duration of 0.2 seconds, four slots are busy on average. Three replicas with two slots each leave four after one failure. That leaves no spare capacity for bursts. Test another replica or more slots against your latency target.

For CPU-bound jobs multiply attempts per second by measured CPU seconds per attempt to estimate cores. For example, 20 × 0.1 needs two fully busy cores before overhead. For memory, measure peak usage of the entire worker container with all slots active. A 600 MiB peak per replica means 1,800 MiB for three and 3,600 MiB during full overlap, before headroom. Recalculate [connection limits](scaling.md) for both builds.
