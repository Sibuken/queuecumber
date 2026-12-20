FROM dispatch-base:local
USER root
RUN python -m pip install --no-cache-dir fastapi uvicorn
COPY dispatch /app/dispatch
USER 10001
