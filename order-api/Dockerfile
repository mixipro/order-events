# Build sa ROOT-om projekta kao kontekstom (zbog deljenog uv.lock i kasnije schemas/):
#   docker build -f order-api/Dockerfile .
# docker-compose ovo radi automatski preko build.context: .
FROM python:3.12-slim

# Donesi uv binarni fajl iz zvanične slike — bez pip install overhead-a.
COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /uvx /bin/

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

# curl za Docker healthcheck
RUN apt-get update && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# 1) Prvo SAMO manifeste → Docker layer cache: dok se pyproject/lock ne menjaju,
#    sloj sa instalacijom zavisnosti se ne reizvršava (brzi rebuild-ovi koda).
COPY pyproject.toml uv.lock ./
COPY order-api/pyproject.toml ./order-api/
RUN uv sync --frozen --package order-api --no-dev --no-install-project

# 2) Pa kod
COPY order-api/app ./order-api/app
WORKDIR /app/order-api

# Pokreni kao non-root (sigurnosna praksa)
RUN useradd --create-home --uid 1000 appuser \
    && chown -R appuser:appuser /app
USER appuser

EXPOSE 8000

HEALTHCHECK --interval=10s --timeout=5s --start-period=20s --retries=5 \
  CMD curl -fsS http://localhost:8000/health/live || exit 1

CMD ["uv", "run", "--no-sync", "--no-dev", "uvicorn", "app.main:app", "--host", "0.0.0.0", "--port", "8000"]