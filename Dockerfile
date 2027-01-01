FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    FASTEMBED_CACHE_PATH=/opt/fastembed_cache \
    CITYOPS_DATA_DIR=/app/data

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl ca-certificates && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY pyproject.toml README.md ./
COPY src ./src
COPY scripts/docker_entrypoint.py ./scripts/docker_entrypoint.py

RUN pip install --no-cache-dir . && \
    mkdir -p /opt/fastembed_cache /app/data && \
    python -c "from fastembed import TextEmbedding; list(TextEmbedding('BAAI/bge-small-en-v1.5').embed(['warmup']))"

RUN useradd --create-home --uid 10001 cityops && \
    chown -R cityops:cityops /app /opt/fastembed_cache

USER cityops
EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=5s --start-period=20s --retries=6 \
    CMD curl -fsS http://127.0.0.1:8000/health || exit 1

ENTRYPOINT ["python", "/app/scripts/docker_entrypoint.py"]