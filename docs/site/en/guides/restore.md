# Restore PostgreSQL and reconcile external operations

A printer accepted a shipping label at 10:04 UTC. You restore the workflow database to 10:03. The receipt is missing from Queuecumber, but the printer still has the job. Keep workers offline until you can account for that job.

Use this guide when the database itself must be restored. If a worker stopped and PostgreSQL is healthy, start with [Inspect a run](inspect.md).

## Choose a recovery point

| What you have | What you can recover |
| --- | --- |
| A logical dump from `pg_dump` | One database at the snapshot used by the dump. Restore it with `pg_restore`. Save roles and settings separately. |
| A physical base backup and continuous archived WAL | A cluster at a chosen point after the backup completed, provided the required write-ahead log segments are available. |

Record the last known good transaction, the first unwanted change, the time zone, the schema version and the worker build. Choose a target in UTC between the two transactions. Verify that the backup and WAL cover it. If the archive has a gap, establish the last reachable point and widen the interval you will reconcile.

## Isolate the databases

1. Stop admission, outbox relays, schedules and automatic worker startup. Block worker access to the database and external providers. Keep the original cluster isolated even if it recovers.
2. Save client acknowledgements, business records, outbox rows and provider receipts outside the affected cluster. Record when requests stopped. Include operations already in flight at the recovery point.
3. Restore into a separate PostgreSQL 15 cluster without workers or outbound network access. For point-in-time recovery, configure `restore_command`, `recovery_target_time` and `recovery_target_action=pause` and create `recovery.signal` before startup. Follow the [PostgreSQL recovery procedure](https://www.postgresql.org/docs/15/continuous-archiving.html) and check the [target settings](https://www.postgresql.org/docs/15/runtime-config-wal.html#RUNTIME-CONFIG-WAL-RECOVERY-TARGET).
4. Confirm the pause in the server logs and check the last replayed transaction. Verify that the last expected change is present and the first unwanted change is absent. If either check fails, keep the cluster isolated and review the target.

## Compare the records

Use a read-only account on the restored copy. The queries below list request keys, open runs and attempts that may need review. The output can contain customer identifiers. Store it privately.

```sql
select namespace,tenant,workflow,key,run_id,expires_at from queuecumber.request_keys;
select run_id,status,revision from queuecumber.runs where closed_at is null;
select a.run_id,a.step_id,a.epoch,a.state,s.effect_id from queuecumber.attempts a
join queuecumber.steps s using(run_id,step_id)
where a.state in ('RUNNING','LOST') or s.state='NEEDS_REVIEW';
```

Match the key within its namespace, tenant and workflow. Compare the run ID and revision with client and outbox records. A request accepted after the target can be missing from every restored table. Check the independent records through the time admission stopped.

| Evidence for the label | Action |
| --- | --- |
| The provider confirms the job for this `effect_id` | Save the receipt and reconcile the existing result. Do not send another print request. |
| The provider confirms the job never existed | Check the [retry policy](recovery.md) and authorise a retry only if safe. |
| The provider cannot confirm the outcome | Keep the operation blocked. Preserve `NEEDS_REVIEW` where present and record who will investigate. |
| The outbox records an accepted run missing from the copy | Reconcile the original intent and external outcome before allowing delivery. Do not extend the delivery window manually. |

## Resume one cluster

Have the database operator complete recovery and repeat the checks. Restore grants, rotate credentials and revoke old sessions. Record the evidence and decision for each discrepancy. Keep admission closed while any affected operation could repeat an unknown effect.

Point clients at one cluster, warm a [compatible build](deploy.md) and restore provider access for a controlled check. Verify the receipt and history of one test operation before resuming normal traffic, schedules, relays and automatic startup. Record the actual recovery time and any lost work.

## Rehearse on disposable data

From the repository root, with Docker and the project Python 3.14 environment, run each drill separately.

```sh
make test-restore
make test-pitr
```

Each command prints its own report directory. The logical drill compares table counts and content hashes and records discrepancies in `reconciliation.json`. The WAL drill creates a base backup, runs `pg_verifybackup` and writes `pitr.json`. Check the following example from a drill, in UTC.

| Event | Time | Expected result |
| --- | --- | --- |
| Third commit | 13:09:31.292242 | Included in `retained` |
| Recovery target | 13:09:31.297807 | Three runs restored |
| Fourth commit | 13:09:31.298769 | Listed in `excluded` |

The drill compares every Queuecumber table at the pause and again after recovery. In a separate transaction it expires an uncertain operation's lease and runs two recovery passes. Expect one attempt, one review event and zero ready commands in `simulated_expiry`. The transaction rolls back. The temporary backup and WAL are deleted when the drill exits. Test access to your production backup storage separately.

[Russian edition](../../ru/guides/restore.md)
