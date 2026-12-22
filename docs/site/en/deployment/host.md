# Run a worker under systemd

The 0.4.1 Linux wheel contains the CLI, worker, Python SDK and embedded migrations. Use CPython 3.14 on x86-64 or ARM64 with glibc 2.28 or newer. You can check the host with `uname -m` and `getconf GNU_LIBC_VERSION`. Rust and Cargo are only needed when building from source.

Place your application in `/opt/queuecumber`. To follow the example, copy [labels.py](https://github.com/Sibuken/queuecumber/blob/master/examples/labels.py) there. The examples live outside the wheel. Create the environment as an unprivileged user.

```bash
cd /opt/queuecumber
python3.14 -m venv .venv
. .venv/bin/activate
```

## Install from a package index

For an offline host, skip this command and use the next section.

```bash
python -m pip install --only-binary=:all: 'queuecumber[postgres]==0.4.1'
```

## Install offline

Use the `offline-cp314-manylinux_2_28_x86_64` artifact from the [Python package workflow](https://github.com/Sibuken/queuecumber/actions/workflows/pypi.yml) for an x86-64 deployment. Choose the run for your published release tag and extract the ZIP into `wheelhouse/`. GitHub retains these artifacts for 14 days. For ARM64 choose the artifact ending in `aarch64`.

For a release with Python 3.15 support, use the matching `offline-cp315-*` artifact and create the environment with `python3.15`. Version 0.4.1 requires Python 3.14.

You can also prepare an empty directory on a connected host with the same Python version, architecture and glibc. Download all wheels including the PostgreSQL dependencies.

```bash
python3.14 -m pip download --only-binary=:all: --dest wheelhouse 'queuecumber[postgres]==0.4.1'
(cd wheelhouse && sha256sum *.whl > SHA256SUMS)
```

Transfer the directory to `/opt/queuecumber/wheelhouse`. On the target, verify the checksums and install locally.

```bash
(cd wheelhouse && sha256sum -c SHA256SUMS)
python -m pip install --no-index --only-binary=:all: --find-links=wheelhouse 'queuecumber[postgres]==0.4.1'
```

## Verify the installation

Run these checks in the activated environment. Expect `queuecumber 0.4.1` and a catalog containing `orders.pack.v1`. If pip cannot find a compatible wheel, check the package named in the error. An internal mirror also needs native dependencies such as `pydantic-core` for the target platform. Keep `--only-binary=:all:` to prevent a source build.

```bash
python -m pip check
queuecumber --version
QUEUECUMBER_APP=labels:app queuecumber catalog export
```

## Register the handlers

Use `QUEUECUMBER_APP=labels:app` and `QUEUECUMBER_BUILD=001` for the [label example](../tutorial/first-workflow.md). Export both variables and a direct migration `QUEUECUMBER_LISTEN_DSN` in the migration shell. Run `queuecumber db migrate` and [assign runtime roles](production.md). Keep the migration login out of the service.

Create a system user `queuecumber` with read and execute access to the application directory and virtual environment. Store these settings in a protected `/etc/queuecumber/worker.env`. Replace both example URLs with runtime connections. The sample assumes a local PostgreSQL endpoint.

```ini
QUEUECUMBER_APP=labels:app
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
ExecStart=/opt/queuecumber/.venv/bin/queuecumber worker start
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

Expect HTTP 200. If startup fails, check `journalctl -u queuecumber` for an import error, missing Python executable or database connection failure. Run `python labels.py` from the same directory with the client connection in `QUEUECUMBER_DSN` to submit a test order. Use `systemctl stop queuecumber` for a [graceful stop](shutdown.md).
