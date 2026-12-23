# Schedule a workflow

Use an interval to run every five minutes. Use cron to run at the same local time each morning. For one future dispatch, use `at`. Each accepted start creates a separate run. A timer inside a workflow keeps the same run.

## Publish recurring work with the application

Save this module as `reports.py`. It reuses the inventory workflow from [the Redis guide](../integrations/redis.md). Use `QUEUECUMBER_APP=reports:app` in the migrator and worker. Publish with `queuecumber db migrate` on a fresh journal and start the worker.

```python
from inventory import app, stock

app.schedule("shop.stock", stock, "BOX-17", tenant="shop", interval=300)
app.schedule(
    "shop.morning",
    stock,
    "BOX-18",
    tenant="shop",
    cron="0 9 * * 1-5",
    zone="Europe/Berlin",
    misfire="COALESCE",
    overlap="LATEST",
)
```

The first rule checks one item every five minutes. If you omit `start`, the first check runs after five minutes. The second checks another item on weekday mornings in Berlin. Seed both keys in Redis. For a faster exercise choose an interval of 10 seconds before publishing.

## Set a one-time reminder or change a rule at runtime

Use a client for the same app, namespace and tenant. Call `await configure(client)` once from application code. The reminder is relative to that call. Recomputing its target on every worker import would change the definition.

```python
from datetime import UTC, datetime, timedelta


async def configure(client):
    await client.schedule(
        "shop.reminder",
        stock,
        "BOX-17",
        at=datetime.now(UTC) + timedelta(minutes=10),
    )
    await client.schedule(
        "shop.audit",
        stock,
        "BOX-18",
        interval=3600,
        misfire="CATCH_UP",
        catch_up=2,
        overlap="PARALLEL",
    )
```

Pass exactly one of `at`, `interval` and `cron`. Supply a timezone-aware instant for `at` or the optional `start` of a recurring rule. Intervals use seconds with millisecond precision. Cron uses five numeric fields in order of minute, hour, day of month, month and day of week. Lists, ranges and steps work. Sunday is 0 or 7. When both day fields are constrained, either can match.

`zone` defaults to UTC. Use an IANA zone available in Python and PostgreSQL. At a daylight saving transition a nonexistent local minute is skipped and a repeated minute can yield two different UTC instants.

## Create the hourly rule in the panel

If you already created `shop.audit` with the client, skip this step. Otherwise, open **Schedules → Create schedule**. Enter `shop.audit` as the ID and select `stock.check.v1`. Set **Frequency** to **Interval** and enter `3600000` milliseconds, equivalent to `interval=3600` in Python. Enter `BOX-18` in **Form** or `"BOX-18"` in **JSON**.

![Hourly shop.audit schedule for stock.check.v1 with CATCH_UP, a limit of two and PARALLEL overlap](../../assets/panel/schedule.png)

Select **CATCH_UP** with a **Catch-up limit** of `2` to keep the last two missed runs. **PARALLEL** allows them to overlap. Check the next five times in the selected time zone. Interval estimates shift when you save. For a one-time run, enter a timestamp with an offset such as `YYYY-MM-DDT12:00:00Z`.

Select **Review schedule**, check the tenant and workflow, then choose **Confirm** to save. When editing an API schedule, re-enter and explicitly replace the input. The panel never loads the previously saved input.

## Inspect and pause

```sql
SELECT name, paused, next_at, pending, skipped, merged
FROM queuecumber.schedules
WHERE name LIKE 'shop.%';
```

A schedule name has one owner. Keep client-managed names separate from code definitions. Publish a changed code definition under a new build. To pause the dynamic rule call `await client.pause_schedule("shop.audit")`. Resume with `await client.pause_schedule("shop.audit", paused=False)`. Pausing leaves existing runs alone. Resuming skips positions missed during the pause. For an unplanned outage see [missed and overlapping runs](schedule-policies.md).
