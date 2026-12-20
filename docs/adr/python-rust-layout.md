# Python and Rust boundaries

We compared [uv](https://github.com/astral-sh/uv), [Ruff](https://github.com/astral-sh/ruff), [Temporal Python SDK](https://github.com/temporalio/sdk-python) and [Dagster](https://github.com/dagster-io/dagster). We kept crates and python at the root and grouped verification by domain under tests with shared helpers in tests/support. Each area has a verification module or acceptance scenario. Module invocation replaces sys.path manipulation.

A standalone Rust binary and pure Python wheel communicate through Protobuf. PyO3 would introduce an ABI and platform builds without an in-process consumer. Revisit this if Rust needs to run inside the interpreter.

The SDK explicitly exports public names from __init__.py. App registration, activities, codecs, workflows and the client have separate modules. Load application modules lazily from trusted configuration. Setuptools includes canonical SQL and OpenAPI resources in the wheel. Test structural changes by installing outside the source tree. Roll back to a matched binary and Python package compatible with the schema and registrations.
