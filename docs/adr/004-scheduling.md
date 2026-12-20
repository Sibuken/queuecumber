# 004 · Coordinating schedulers in PostgreSQL

Accepted for the trusted PostgreSQL 15 profile on December 20, 2026.

## Routes and fairness

Persistent routes come from the registration catalog. Each session serves one queue and advertises temporary pool availability. Handler, version and policy determine registration identity. Give incompatible handlers a new name. Activation requires ready compatible sessions for every route.

A database cursor per namespace, queue and pool stores the position in a twelve-start cycle and the last key in each class. Only dispatch advances it. Sort ready commands for one key by due time and ID. Replicas skip locked cursors until the next scan. Examine up to 32 candidates per class and position. Measure contention and search cost before changing batch size. Weights govern start counts. Handler durations can differ.

Registration turns selectors like `lambda x: x` and `lambda x: x.project.id` into JSON paths. Supply computed keys as dedicated string fields so transactions can extract them without executing user code. Quotas use namespace, limit name and key. Mutual exclusion uses namespace and explicit key. REJECT refuses external submissions, reports RESOURCE_CONFLICT to child positions and increments skipped ticks for schedules. Return group slots and distributed reservations once. Track actual admission so that an early failure outside the window cannot release someone else's slot.

## Rate limits

A shared token bucket uses database time and one row per namespace, policy and key. Commit admission with the attempt. Each Python request gets a correlation ID. Bind the policy and key even while waiting. After learning the next check time, Python releases the control channel and closes the transaction while retaining the attempt and slot. Reuse the ID after disconnection. Reconcile timed-out effects normally. Lost processes do not refund admissions. New policy settings require a new name.

## Calendar

Each stable schedule name has one owner. Code definitions are versioned by build. Pauses survive version changes. Resuming skips ticks missed during the pause. Claim at most 16 rows using SKIP LOCKED. Advance the cursor, create the run and record a unique schedule name and UTC instant together. By default retain only the latest pending instant during overlap. Queue time starts at actual eligibility.

Five-field numeric cron supports lists, ranges and steps. Sunday is 0 or 7. When both day fields are constrained, either may match. Evaluate real UTC instants in the IANA zone. Skip nonexistent times and emit two positions for repeated times. Search at most eight years. Counting missed cron ticks grows with their number. Fixed periods use interval arithmetic. SKIP tolerates less than one second of scheduler delay. COALESCE selects the latest tick. CATCH_UP takes the latest 1–100 ticks in chronological order. Apply LATEST, SKIP or PARALLEL overlap afterward.

## Compatibility and rollback

Migrate under a common lock. Older definitions inherit default, normal and their prior version. Upgrade workers before enabling new routes and PermitRequest. To roll back, pause schedules, stop new starts, drain attempts and preserve unresolved reviews. Restore a build compatible with all open histories. Keep schedule positions, reservations, admissions and history.
