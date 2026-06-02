# ── Stage 1: dependency builder ──────────────────────────────────────────────
# Installs all packages into a prefix we can copy cleanly.
# Build-time deps (gcc, libpq-dev) stay here; final image gets only runtime.
FROM python:3.12.4-slim-bookworm AS deps

WORKDIR /build

RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc \
        libpq-dev \
    && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml .
RUN pip install --no-cache-dir --prefix=/install .


# ── Stage 2: runtime ─────────────────────────────────────────────────────────
FROM python:3.12.4-slim-bookworm AS runtime

# Runtime-only system dep (libpq shared lib needed by asyncpg/psycopg)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Non-root user — never run app as root in production
RUN groupadd --gid 1001 app && useradd --uid 1001 --gid app --no-create-home app

WORKDIR /app

# Pull installed packages from builder stage
COPY --from=deps /install /usr/local

# App source — copy last so code changes don't bust dep layer cache
COPY --chown=app:app app/ app/
COPY --chown=app:app alembic/ alembic/
COPY --chown=app:app alembic.ini .
COPY --chown=app:app cmd/api/main.py .

USER app

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONFAULTHANDLER=1 \
    PYTHONHASHSEED=random \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

EXPOSE 8000

# Migrate then serve. uvicorn workers=1 — scale via replicas, not threads.
CMD ["sh", "-c", "alembic upgrade head && uvicorn main:app --host 0.0.0.0 --port 8000 --workers 1 --no-access-log"]
