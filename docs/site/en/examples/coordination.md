# Snapshots, batches and quotas

Each tab shows the `__init__.py` of a separate example package. These modules register workflows for a test environment. They use their own applications and are outside the [demo worker catalog](stack.md).

- **snapshot** creates a volume snapshot and polls its status. Follow `ctx.effect_id` into the provider call, then inspect `check_effect` to see how to [reconcile an uncertain result](../guides/recovery.md).
- **vm_batch** starts up to ten child workflows at once. Compare how `batch` handles a failed branch with how `saga` registers compensations.
- **scheduler** routes work to queues. Compare `reject` and `wait` when two runs need the same disk. See [queue diagnostics](../guides/queues.md) to investigate blocked work.

{% list tabs %}

- snapshot

  {% code "/examples/snapshot/__init__.py" lang="python" %}

- vm_batch

  {% code "/examples/vm_batch/__init__.py" lang="python" %}

- scheduler

  {% code "/examples/scheduler/__init__.py" lang="python" %}

{% endlist %}

[Provider simulator and test fixtures on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples/lab) · [Signals and batches](../guides/coordination.md)
