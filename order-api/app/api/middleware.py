"""Middleware: svaki request dobija correlation ID.

Čita se iz X-Correlation-Id header-a (ako ga klijent posalje — npr. API
gateway uzvodno), ili se generiše nov. Vezuje se za contextvar (da ga sve
log linije pokupe) i vraća u response header-u (da ga klijent vidi).
"""
from __future__ import annotations

from uuid import uuid4

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request

from app.core.logging import correlation_id_var

HEADER_NAME = "X-Correlation-Id"


class CorrelationIdMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next):
        cid = request.headers.get(HEADER_NAME) or str(uuid4())
        token = correlation_id_var.set(cid)
        try:
            response = await call_next(request)
        finally:
            # Resetuj contextvar posle request-a (čistoća — sledeći request
            # ne sme da nasledi ovaj cid).
            correlation_id_var.reset(token)
        response.headers[HEADER_NAME] = cid
        return response
