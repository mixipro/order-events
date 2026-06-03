"""Order API — FastAPI aplikacija (Faza 4: outbox + dispatcher)."""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from app.api import health, orders
from app.api.middleware import CorrelationIdMiddleware
from app.core.config import get_settings
from app.core.logging import configure_logging, get_logger
from app.core.metrics import ORDERS_RECEIVED
from app.infrastructure.kafka_producer import KafkaProducer
from app.infrastructure.outbox import Outbox
from app.services.outbox_dispatcher import OutboxDispatcher

log = get_logger("order-api.main")


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = get_settings()
    configure_logging(level=settings.log_level, as_json=settings.log_json)

    # 1. Outbox (Postgres pool)
    outbox = Outbox(
        settings.database_url,
        min_size=settings.db_pool_min_size,
        max_size=settings.db_pool_max_size,
    )
    await outbox.connect()

    # 2. Kafka producer (async, idempotent)
    producer = KafkaProducer(settings)
    await producer.start()

    # 3. Dispatcher (pozadinski task)
    dispatcher = OutboxDispatcher(outbox=outbox, producer=producer, settings=settings)
    await dispatcher.start()

    app.state.settings = settings
    app.state.outbox = outbox
    app.state.producer = producer
    app.state.dispatcher = dispatcher
    app.state.ready = True
    log.info("app.ready", kafka=settings.kafka_bootstrap_servers, db="connected")

    yield

    # Graceful shutdown: zaustavi dispatcher, pa producer, pa zatvori bazu.
    app.state.ready = False
    await dispatcher.stop()
    await producer.stop()
    await outbox.close()
    log.info("app.stopped")


def create_app() -> FastAPI:
    app = FastAPI(title="Order API", version="2.0.0", lifespan=lifespan)

    # CORS — dozvoli dashboard-u da zove API iz browsera.
    # U produkciji bi allow_origins bio konkretan domen, ne "*".
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.add_middleware(CorrelationIdMiddleware)
    app.include_router(health.router)
    app.include_router(orders.router)

    @app.exception_handler(RequestValidationError)
    async def _validation_handler(_: Request, exc: RequestValidationError):
        ORDERS_RECEIVED.labels(result="invalid").inc()
        return JSONResponse(status_code=422, content={"error": "invalid_request", "details": exc.errors()})

    return app


app = create_app()
