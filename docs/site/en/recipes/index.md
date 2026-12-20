# Practical recipes

Choose a scenario and run its failure case in a test namespace. Each example defines its own handlers unless it explicitly imports another recipe.

| Application | What to verify |
| --- | --- |
| [Accept a webhook](../guides/keys.md) | Deliver one event twice and compare run IDs |
| [Reserve stock and charge a card](../guides/saga.md) | Reject the shipment and verify the refund precedes the release |
| [Process a directory of files](files.md) | Omit one file and locate the failed child |
| [Sync a paginated API](sync.md) | Retry a page without duplicating writes |
| [Wait for a manager](../guides/coordination.md) | Deliver a decision before the wait and repeat the signal |
| [Schedule a report](reports.md) | Let approval expire before publication |
| [Provision virtual machines](vms.md) | Reject one reservation request during creation and inspect cleanup |

Start with the [complete warehouse application](../tutorial/application.md) for the API, database and worker setup. Browse [repository examples](../examples/index.md) for runnable projects.
