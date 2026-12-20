FROM python:3.14-slim-trixie@sha256:f184ac0582d6fbb935f7398493e0e2dc0a378afb0ee0ce9fe9cf42529e419f76
WORKDIR /app
RUN pip install --no-cache-dir 'uv~=0.7.2'
COPY pyproject.toml .
COPY examples/pyproject.toml examples/uv.lock examples/
RUN uv sync --project examples --locked --no-install-project --no-install-package queuecumber --compile-bytecode
COPY python/queuecumber python/queuecumber
COPY contracts/openapi.yaml python/queuecumber/contracts/openapi.yaml
COPY examples examples
ENV PATH="/app/examples/.venv/bin:${PATH}" PYTHONPATH=/app/python:/app PYTHONDONTWRITEBYTECODE=1 HOME=/tmp
RUN python -m compileall -q python examples/benchmark
USER 10001
