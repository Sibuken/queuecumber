FROM rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 AS build
WORKDIR /src
COPY Cargo.* rust-toolchain.toml ./
COPY crates crates
COPY spec/contracts/executor.proto spec/contracts/
RUN cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked && cargo build --locked
FROM build AS release-build
RUN cargo build --locked --release
FROM python:3.13-slim-bookworm@sha256:e7eb637a371cde6969075753238611dfda78dc9eeea4b5790708ebf4f1addee7 AS base
WORKDIR /app
FROM base AS test
COPY requirements.lock .
RUN pip install --require-hashes --no-cache-dir -r requirements.lock
COPY --from=build /src/target/debug/queuecumber /usr/local/bin/
COPY . .
RUN protoc -I spec/contracts --descriptor_set_out=/tmp/executor.pb executor.proto && \
    sha256sum python/queuecumber/executor_pb2.py python/queuecumber/executor_pb2.pyi crates/queuecumber/src/messages.in >/tmp/checks && \
    protoc -I spec/contracts --pyi_out=python/queuecumber executor.proto && python tools/generate.py /tmp/executor.pb && sha256sum -c /tmp/checks && \
    ruff check . && ruff format --check .
ENV PYTHONPATH=/app/python:/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
RUN queuecumber --version && python -c "import queuecumber"
CMD ["queuecumber","worker","start"]

FROM base AS runtime
COPY deploy/runtime.lock .
RUN pip install --no-cache-dir --require-hashes -r runtime.lock
COPY --from=release-build /src/target/release/queuecumber /usr/local/bin/
COPY python/queuecumber python/queuecumber
COPY examples examples
COPY migrations python/queuecumber/migrations
COPY spec/contracts/openapi.yaml python/queuecumber/contracts/openapi.yaml
ENV PYTHONPATH=/app/python:/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
RUN queuecumber --version && python -c "import queuecumber.executor, queuecumber.management"
CMD ["queuecumber","worker","start"]
