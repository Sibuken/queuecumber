# Run a worker under systemd

On a Linux host, place a checkout in `/opt/queuecumber`. Install uv, Python 3.14 and the project's pinned Rust toolchain. Build as an unprivileged user. The worker looks for `python` on its PATH.

```bash
cd /opt/queuecumber
uv sync --locked --no-dev --extra postgres
cargo build --release --locked
export PATH="$PWD/.venv/bin:$PWD/target/release:$PATH"
queuecumber --version
python -c "from examples.labels import app"
```

## Register the handlers

Use `QUEUECUMBER_APP=examples.labels:app` and `QUEUECUMBER_BUILD=001` for the [label example](../tutorial/first-workflow.md). Export both variables and a direct migration `QUEUECUMBER_LISTEN_DSN` in the migration shell. Run `queuecumber db migrate` and [assign runtime roles](production.md). Keep the migration login out of the service.

Create a system user `queuecumber` with read and execute access to the checkout and virtual environment. Store these settings in a protected `/etc/queuecumber/worker.env`. Replace both example URLs with runtime connections. The sample assumes a local PostgreSQL endpoint.

```ini
QUEUECUMBER_APP=examples.labels:app
QUEUECUMBER_BUILD=001
QUEUECUMBER_DSN=postgresql://worker@127.0.0.1/qc
QUEUECUMBER_LISTEN_DSN=postgresql://worker@127.0.0.1/qc
QUEUECUMBER_POOLS='{"workflow":1,"async_io":2}'
QUEUECUMBER_TERMINATION_MS=50000
```

## Start the service

Save the unit as `/etc/systemd/system/queuecumber.service`. `KillMode=mixed` sends the initial termination signal to the supervisor so it can finish active attempts with its Python children.

```ini
[Unit]
Description=Queuecumber worker
After=network-online.target
Wants=network-online.target

[Service]
User=queuecumber
WorkingDirectory=/opt/queuecumber
Environment=PATH=/opt/queuecumber/.venv/bin:/usr/local/bin:/usr/bin:/bin
EnvironmentFile=/etc/queuecumber/worker.env
ExecStart=/opt/queuecumber/target/release/queuecumber worker start
Restart=on-failure
KillMode=mixed
TimeoutStopSec=60s

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl daemon-reload
sudo systemctl enable --now queuecumber
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8080/readyz
```

Expect HTTP 200. If startup fails, check `journalctl -u queuecumber` for an import error, missing Python executable or database connection failure. Run `python -m examples.labels` from the same checkout with the client connection in `QUEUECUMBER_DSN` to submit a test order. Use `systemctl stop queuecumber` for a [graceful stop](shutdown.md).
