# Execution and replay

A workflow can take days even though each visit to Python takes milliseconds. To see why, follow the order from [the tutorial](../tutorial/first-workflow.md).

![Replay resumes after the timer and activity](../../assets/flows/execution-en.svg)

[Follow the run states](lifecycle.md) for each step.

## One order, several visits to Python

1. The client commits a start request. PostgreSQL stores the request key, a run, its first event and a command.
2. A worker with a free slot claims a command. Python runs `pack` until it reaches `ctx.sleep`. The worker records the timer and releases the slot.
3. When the timer is due, a worker calls `pack` from the beginning with its history. The recorded timer has already fired, so execution advances to `label`.
4. An activity executor computes the label. The next workflow activation reads that result from history and returns it to the caller.

A **run** is one execution with one history. An **activation** is one visit to workflow code. An **attempt** is one worker's claim on work. A retry creates another attempt in the same run.

## Why ordinary Python sometimes surprises you

Imagine choosing a warehouse with `random.choice` in `pack`. The next activation might choose another warehouse for the same order. Queuecumber restricts workflow code and checks replay against recorded decisions. A mismatch can leave the run in `NON_DETERMINISTIC`.

Keep network requests, system time, random choices and file operations in activities. In workflows, use `await ctx.now()` for recorded time and `await ctx.sleep(seconds=...)` for a durable delay. Preserve handler names, input schemas and the meaning of decisions while old histories remain open.

## What happens when a worker disappears?

The worker renews a lease for each live attempt. Once the lease expires, the old worker cannot commit an answer for that attempt. A later owner can recover eligible work. PostgreSQL remains the source of truth even if a notification is lost.

A database can reject a stale answer after a printer has already printed. For that reason you must also design [safe external effects](../guides/recovery.md).
