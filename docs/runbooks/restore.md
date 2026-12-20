# Backup and recovery

1. Record UTC time, schema version, image digests and WAL position. Archive WAL and take regular full backups for point-in-time recovery. Keep backups off the original host and regularly test restoration.
2. Stop intake, relay, schedules and automatic wakeup. Fence workers from the provider and database before restoring. Preserve independent evidence of accepted operations.
3. Start a clean PostgreSQL 15 instance without outbound access or workers. Restore a logical copy using `pg_restore --exit-on-error --no-owner --no-acl -d restored backup.dump` or replay WAL to the chosen point. Compare run IDs, revisions, states and keys. Never connect both journals to one provider simultaneously.

```sql
select namespace,tenant,workflow,key,run_id,expires_at from queuecumber.request_keys;
select run_id,status,revision from queuecumber.runs where closed_at is null;
select a.run_id,a.step_id,a.epoch,a.state,s.effect_id from queuecumber.attempts a
join queuecumber.steps s using(run_id,step_id)
where a.state in ('RUNNING','LOST') or s.state='NEEDS_REVIEW';
```

4. Match keys against the business database, client receipts and independent provider records. Keep admission closed while any outcome remains uncertain. Reconcile by effect_id. Document operator decisions and evidence. Never automatically repeat unconfirmed creation or manually extend the outbox window.
5. Restore grants, rotate secrets and revoke previous sessions. After reconciliation, point clients to one database, warm a compatible group, restore provider access and verify a control operation. Then resume schedules, relay and wakeup. Record actual data loss, recovery time and reasons for differences.

## Logical restore drill

Run `make test-restore` from the repository root with Docker and Python 3.14. The drill creates disposable databases and isolates the receiver with --network none.

1. Prepare a waiting timer, a ready command and a non-idempotent attempt without a recorded outcome.
2. Export a read-only REPEATABLE READ snapshot with row counts and checksums. Take a matching dump and accept a fourth run outside the snapshot.
3. Restore with pg_restore --single-transaction. Compare tables and verify that the first three runs returned. Flag the fourth for reconciliation.
4. In separate transactions on the copy, alter history and remove a timer, ready command and request keys. Verify detection for each change.
5. Simulate lease expiry and run recovery twice. Expect one attempt, one NeedsReview event and no ready command to repeat the uncertain effect.

Compare the tables in backup-manifest.json and restore-manifest.json. Inspect reconciliation.json for detected changes, post-snapshot runs and uncertain operations. The drill targets small test tables. Verify permissions, ownership, sequences and external effects separately.

## Point-in-time recovery with WAL

Run `make test-pitr` in the same environment. It creates a separate PostgreSQL 15 cluster and disposable Docker volume. Keep these settings isolated from production.

1. Enable WAL archiving, take a physical base backup with pg_basebackup and verify it with pg_verifybackup. Create the test runs after the backup.
2. Record the server's UTC time after three runs and accept a fourth. Verify commit timestamps fall on the intended sides of the target.
3. In a network-isolated container, copy data from the read-only volume, create recovery.signal and set restore_command, recovery_target_time and recovery_target_action=pause. Once paused, compare table contents and run IDs against the target state.
4. Call pg_wal_replay_resume(), wait for recovery to finish, repeat reconciliation and verify expired-lease handling.

Inspect pitr.json in the printed report directory. The target field holds the recovery point, commits lists timestamps, retained lists restored runs and excluded identifies work for manual reconciliation. See commands.log for PostgreSQL's stopping point. Cleanup removes the test archive and volume. Store production archives independently and verify availability.

See [PostgreSQL 15 continuous archiving](https://www.postgresql.org/docs/15/continuous-archiving.html) and [recovery target parameters](https://www.postgresql.org/docs/15/runtime-config-wal.html#RUNTIME-CONFIG-WAL-RECOVERY-TARGET).
