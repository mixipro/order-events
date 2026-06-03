"""Health i metrics endpointi.

Razlika liveness vs readiness:
* /health/live  → "proces je živ". Ako padne, orkestrator (k8s) restartuje.
* /health/ready → "spreman za saobraćaj". Ako padne, orkestrator prestaje
  da šalje request-e (ali NE restartuje) — npr. dok se konekcije podižu.
"""
from __future__ import annotations

from fastapi import APIRouter, Request, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

router = APIRouter(tags=["ops"])


@router.get("/health/live", include_in_schema=False)
async def live() -> dict:
    return {"status": "ok"}


@router.get("/health/ready", include_in_schema=False)
async def ready(request: Request) -> Response:
    is_ready = getattr(request.app.state, "ready", False)
    if is_ready:
        return Response('{"status":"ok"}', media_type="application/json")
    return Response(
        '{"status":"starting"}',
        media_type="application/json",
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    )


@router.get("/metrics", include_in_schema=False)
async def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@router.get("/outbox/stats", tags=["ops"])
async def outbox_stats(request: Request) -> dict:
    """Read-only outbox pregled za dashboard (pending vs published, recent)."""
    outbox = request.app.state.outbox
    return await outbox.stats()
