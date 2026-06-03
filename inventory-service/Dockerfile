# Build sa ROOT-om projekta kao kontekstom:  docker build -f inventory-service/Dockerfile .
FROM python:3.12-slim

COPY --from=ghcr.io/astral-sh/uv:0.5.11 /uv /uvx /bin/

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy

WORKDIR /app

# (curl ovde nije nužan jer nema HTTP healthcheck — dodaćemo ops server u Fazi 3)

COPY pyproject.toml uv.lock ./
COPY inventory-service/pyproject.toml ./inventory-service/
RUN uv sync --frozen --package inventory-service --no-dev --no-install-project

COPY inventory-service/app ./inventory-service/app
WORKDIR /app/inventory-service

RUN useradd --create-home --uid 1000 appuser && chown -R appuser:appuser /app
USER appuser

CMD ["uv", "run", "--no-sync", "--no-dev", "python", "-m", "app.main"]

EXPOSE 8001