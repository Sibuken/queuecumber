FROM rust:1.100.1-alpine@sha256:1906bb6dd3d6de828a5b0707f06fb35c1f1de4e79c3bceb0193df54e7caa6d32 AS build
WORKDIR /src
COPY Cargo.* rust-toolchain.toml ./
COPY crates crates
COPY contracts/executor.proto contracts/openapi.yaml contracts/
RUN cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings && cargo test --locked && cargo build --locked
FROM build AS release-build
RUN cargo build --locked --release
FROM python:3.15-slim-trixie@sha256:614f36057c9e5cc2d5e0f537d9e6986170e27bc010d05aefe969ab3e11da9f5f AS base
WORKDIR /app
FROM base AS test
COPY requirements.lock .
RUN pip install --require-hashes --no-cache-dir -r requirements.lock
COPY --from=build /src/target/debug/queuecumber /usr/local/bin/
COPY . .
RUN protoc -I contracts --descriptor_set_out=/tmp/executor.pb executor.proto && \
    sha256sum python/queuecumber/_runtime/executor_pb2.py python/queuecumber/_runtime/executor_pb2.pyi crates/queuecumber/src/messages.in >/tmp/checks && \
    protoc -I contracts --pyi_out=python/queuecumber/_runtime executor.proto && python tools/generate.py /tmp/executor.pb && sha256sum -c /tmp/checks && \
    ruff check . && ruff format --check .
ENV PYTHONPATH=/app/python:/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
RUN queuecumber --version && python -c "import queuecumber"
CMD ["queuecumber","worker","start"]

FROM scratch AS subscription-worker
COPY --from=release-build /src/target/release/queuecumber /queuecumber
USER 10001
ENTRYPOINT ["/queuecumber", "worker", "start", "--subscriptions-only"]
FROM base AS runtime
COPY requirements-runtime.lock .
RUN pip install --no-cache-dir --require-hashes -r requirements-runtime.lock
COPY --from=release-build /src/target/release/queuecumber /usr/local/bin/
COPY python/queuecumber python/queuecumber
COPY examples examples
RUN python -m compileall -q /app/python /app/examples
ENV PYTHONPATH=/app/python:/app PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
USER 10001
RUN queuecumber --version && python -c "import queuecumber._runtime.executor, queuecumber._runtime.catalog"
CMD ["queuecumber","worker","start"]
