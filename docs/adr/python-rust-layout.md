# Python and Rust boundaries

We compared [uv](https://github.com/astral-sh/uv), [Ruff](https://github.com/astral-sh/ruff), [Temporal Python SDK](https://github.com/temporalio/sdk-python) and [Dagster](https://github.com/dagster-io/dagster). We kept crates and python at the root and grouped verification by domain under tests with shared helpers in tests/support. Each area has a verification module or acceptance scenario. Module invocation replaces sys.path manipulation.

The Rust supervisor and Python executors communicate through Protobuf in separate processes. Maturin packages the executable as a wheel script with `bindings = "bin"`. The platform wheel installs the CLI, worker and SDK together without a Python extension ABI. Revisit PyO3 if Rust needs to run inside the interpreter.

Through 0.4.0 the universal wheel shipped only the SDK. Operators had to match it to a separate Rust build. Publishing platform wheels alone avoids starting a source build on a restricted host. Additional targets require a matching runner and binary dependencies. Use the offline artifact to carry all pinned dependencies into a restricted network.

## Public and private modules

The wheel exports the application and client API from `queuecumber`. A structural `Backend` protocol keeps custom clients independent of database drivers. A caller-owned SQLAlchemy engine selects `queuecumber.postgres.Postgres`. With a separate application database, `queuecumber.outbox.Outbox` takes the caller's active session and requires no engine. `OutboxStart` supports joins and delivery status queries. Both submission paths share registration, authorization and request validation.

The private `_runtime` package contains the executor, generated protocol bindings, registry, catalog exporter and transactional Python callback. Replaying a workflow uses Python coroutine semantics and reconstructs application dataclasses. A manual start hook uses a real psycopg connection so application writes, the new run, audit and receipt commit together. Moving these operations across processes would require a new hook contract.

The Rust executable owns the HTTP API, CLI, Compose watcher, webhook dispatcher, outbox relay, telemetry export and the embedded OpenAPI document. The PostgreSQL crate owns pooling, listeners, migration SQL, operator scripts and journal operations. A trusted catalog exported during the application build allows migration and monitoring on a host without Python.

## Migration transaction

The PostgreSQL crate embeds [Refinery migrations](https://docs.rs/refinery/latest/refinery/). A small adapter runs them on the existing tokio-postgres transaction. It keeps an advisory lock, DDL, `queuecumber.schema_migrations`, protocol validation and publication of handlers, rate policies and schedules in one commit. A registration failure rolls back the installation. SQLx would add a second PostgreSQL driver. Reconsider that trade-off if the rest of the adapter switches drivers.

The application database receives only `qc_starts` and its indexes. Its installer takes the same advisory lock and never writes a revision table. Exercise installation with PostgreSQL 15, compare the ORM mapping to the live table and test delivery after interruption.

## Verification and rollback

Install the platform wheel outside the repository from a directory of local wheels. Check the base package without PostgreSQL dependencies, then the extra with a caller-owned session. Keep only the virtual environment on PATH and check the binary version and catalog export. New journal installations start with the native baseline. Keep previous deployments with their matching database and binary. Restore a backup before reverting incompatible schema changes.
