# Queuecumber documentation

Queuecumber runs Python workflows backed by PostgreSQL. A Rust worker dispatches work to Python processes. If the worker disappears while a workflow waits, another worker can continue from the recorded history.

Start with [Your first workflow](tutorial/first-workflow.md). You will submit a packing order twice, see the same run ID both times and inspect what PostgreSQL recorded. Docker Compose is enough for the tutorial.

## Find your way around

| Your question | Start here |
| --- | --- |
| What belongs in a workflow and what belongs in an activity? | [Execution and replay](concepts/execution.md) |
| The client lost the response. Can I send the request again? | [Starting work safely](guides/start.md) |
| The payment provider timed out. Is a retry safe? | [Retries and uncertain effects](guides/recovery.md) |
| How can I wait for approval or process a batch? | [Signals and child workflows](guides/coordination.md) |
| How do I find a stalled order? | [Inspect a run](guides/inspect.md) |
| How do I replace a worker without breaking a long operation? | [Deploy and drain](guides/deploy.md) |
| What should I check before restarting workers after restoring the database? | [Restore PostgreSQL and reconcile operations](guides/restore.md) |

## Look up a detail

* [Python SDK](reference/python.md) covers registration, timeouts and client calls.
* [Configuration](reference/configuration.md) lists process settings and probes.
* [Command line](reference/cli.md) covers authentication, reading state and changing it.

This guide describes the PostgreSQL 15 profile in the [source repository](https://github.com/Sibuken/queuecumber). Release acceptance is in progress. The examples use disposable data.

[Russian edition](../ru/index.md)
