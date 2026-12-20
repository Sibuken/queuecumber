# Shared application and launcher

The [order API](orders.md), [cutting planner](workloads.md) and [carrier lookup](prefect.md) use the same application. Start with `application.py` to see who opens and closes the database connection pool. In `catalog.py`, follow the imports that register handlers with the worker. The settings in `settings.py` come from environment variables.

{% list tabs %}

- application.py

  {% code "/examples/application.py" lang="python" %}

- catalog.py

  {% code "/examples/catalog.py" lang="python" %}

- settings.py

  {% code "/examples/settings.py" lang="python" %}

{% endlist %}

## Start temporary services

The launcher builds the worker, starts the services needed for the selected example and checks their output. Find `journal`, `orders` and `relay` in the Compose file to follow a start request across databases. The credentials here are for local testing only.

{% list tabs %}

- compose.yaml

  {% code "/examples/compose.yaml" lang="yaml" %}

- stack.py

  {% code "/examples/stack.py" lang="python" %}

{% endlist %}

[Browse all examples](index.md) · [Source on GitHub](https://github.com/Sibuken/queuecumber/tree/master/examples)
