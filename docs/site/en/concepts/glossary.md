# Queuecumber glossary

In [the order service](../tutorial/application.md), the same order can appear in several systems. Identify the boundary before copying an ID into a log search or retry request.

| Term | Meaning in an order service |
| --- | --- |
| Workflow | An async Python function that decides what happens next. |
| Run | One execution with its own `run_id`, state and event history. |
| Activation | One visit to workflow code with the history available so far. |
| Activity | A handler that performs work such as contacting a carrier. |
| Step | One recorded decision within a run. Use `step_id` together with `run_id`. |
| Attempt | One claim on work. A retry gets a new `attempt_id`. |
| Effect | An operation in another system. The same logical write keeps its `effect_id` across attempts. |
| Lease and epoch | A temporary right to commit a result and the generation that identifies its owner. |
| Journal | PostgreSQL tables and routines that track commands, attempts, timers and history. |
| Replay | Running workflow code against recorded answers to recover the next decision. |
| Worker | A Rust process that claims commands, renews leases and supervises Python executors. |
| Pool and slot | A group of executors for one kind of work and one unit of concurrent capacity. |
| Catalog and build | Registered handler definitions and the identifier of a deployable version. |
| Namespace and tenant | A scope for related work and an application partition inside it. |
| Outbox and relay | A start request stored with the order and the process that delivers it to the journal. |
| Compensation | A separate operation that reverses a business effect, such as a refund. |

[Architecture](architecture.md) · [Run states](lifecycle.md) · [Request keys](../guides/keys.md)
