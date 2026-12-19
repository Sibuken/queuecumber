FROM rust:1.96.0-bookworm AS build
WORKDIR /src
COPY Cargo.* rust-toolchain.toml ./
COPY crates crates
COPY spec/contracts/executor.proto spec/contracts/
RUN cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked && cargo build --locked
FROM python:3.13-slim-bookworm
WORKDIR /app
COPY requirements.lock .
RUN pip install --no-cache-dir -r requirements.lock
COPY --from=build /src/target/debug/queuecumber /usr/local/bin/
COPY . .
RUN protoc -I spec/contracts --descriptor_set_out=/tmp/executor.pb executor.proto && \
    sha256sum python/queuecumber/executor_pb2.py python/queuecumber/executor_pb2.pyi crates/queuecumber/src/messages.in >/tmp/checks && \
    protoc -I spec/contracts --pyi_out=python/queuecumber executor.proto && python tools/generate.py /tmp/executor.pb && sha256sum -c /tmp/checks && \
    ruff check python examples tests tools runtime_tests workflow_tests scheduling_tests && ruff format --check python examples tests tools runtime_tests workflow_tests scheduling_tests
ENV PYTHONPATH=/app/python:/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
RUN queuecumber --version && python -c "import queuecumber"
CMD ["queuecumber","worker","start"]
