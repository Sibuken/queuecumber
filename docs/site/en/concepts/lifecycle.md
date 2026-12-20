# Follow a run from submission to completion

Save `run_id` when accepting an order. Read `await handle.status()` to choose the next action. The diagram shows common paths. A queued run can also expire or be cancelled before it ever starts.

![A running workflow can wait, resume, finish, stop for review or enter cancellation](../../assets/flows/lifecycle.svg)

| State | What to check | Possible next step |
| --- | --- | --- |
| `QUEUED` | Queue, active build, limits, queue timeout | A compatible worker claims the first activation. |
| `RUNNING` | Last committed decision and current attempt | A new command can put the run into `WAITING`. |
| `WAITING` | Timer, signal, activity, retry or child | When the answer is recorded, the workflow can run again. |
| `NEEDS_REVIEW` | Unknown effect or stopped compensation | [Check the receipt](../guides/recovery.md) or [resume compensation](../guides/saga.md). |
| `NON_DETERMINISTIC` | First divergent command | Preserve history and [check compatibility](../guides/evolution.md). |
| `CANCELLING` | Active attempt or children | Wait for a recorded outcome. An uncertain write may still require review. |
| `SUCCEEDED` | Result and any failed children | Retrieve the result. Inspect the batch summary separately. |
| `FAILED`, `CANCELLED`, `TIMED_OUT` | History and effects already committed | A deliberate rerun creates a new run. |

Only the last two rows contain closed outcomes. `handle.result()` returns a value for success and raises `WorkflowFailed` for the other closed outcomes. Set a client timeout for open runs, including those awaiting review. When it expires, inspect the same ID before deciding whether to [cancel](../guides/cancellation.md).

[Inspect an attempt](../guides/inspect.md) · [Terminology](glossary.md)
