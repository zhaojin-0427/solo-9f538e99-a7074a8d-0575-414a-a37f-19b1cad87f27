# Stdlib-only Python service: relay, index receiver and cold backup share one
# image and select their role via `--role` / `--name`.
FROM python:3.11-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    MALLOC_ARENA_MAX=2 \
    PYTHONPATH=/app/src

WORKDIR /app

# Only the standard library is needed, so the image builds without network
# access to PyPI.
COPY src /app/src

EXPOSE 8080 8081 8082

# The same entrypoint serves all three roles.
ENTRYPOINT ["python3", "-m", "solo_relay.main"]
