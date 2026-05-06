# ═══════════════════════════════════════════════════════════════════════════
# Control Tower - Python Service (Monitoring & Management)
# ═══════════════════════════════════════════════════════════════════════════

FROM python:3.13-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONFAULTHANDLER=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Install UV
COPY --from=ghcr.io/astral-sh/uv:latest /uv /usr/local/bin/uv

# ═══════════════════════════════════════════════════════════════════════════
# Dependencies stage
# ═══════════════════════════════════════════════════════════════════════════

FROM base AS dependencies

COPY pyproject.toml README.md ./
COPY src ./src

RUN uv venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

RUN uv pip install ".[dev]"

RUN opentelemetry-bootstrap -a requirements | uv pip install -r /dev/stdin

# ═══════════════════════════════════════════════════════════════════════════
# Production stage
# ═══════════════════════════════════════════════════════════════════════════

FROM base AS production

COPY --from=dependencies /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:$PATH"

COPY src ./src

WORKDIR /app

RUN useradd --create-home --shell /bin/bash appuser
USER appuser

EXPOSE 8005

HEALTHCHECK --interval=30s --timeout=10s --start-period=5s --retries=3 \
    CMD curl -f http://localhost:8005/health || exit 1

CMD ["opentelemetry-instrument", "python", "-m", "reinvention_ai_control_tower"]