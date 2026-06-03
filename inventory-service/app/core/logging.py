"""Strukturisano JSON logovanje sa correlation ID propagacijom.

Svaka log linija je jedan JSON objekat. correlation_id se vezuje za svaki
request preko middleware-a i automatski se pojavljuje u svakoj log liniji
tog request-a — bez da ga ručno prosleđujemo kroz svaku funkciju.

Mehanizam: contextvars. To je kao "thread-local" promenljiva, ali radi i
kroz async/await pozive. Postavimo je jednom po request-u, čita se svuda.
"""
from __future__ import annotations

import logging
import sys
from contextvars import ContextVar
from typing import Any

import structlog

# Globalni "slot" za correlation ID trenutnog request-a.
correlation_id_var: ContextVar[str | None] = ContextVar("correlation_id", default=None)


def _add_correlation_id(_: Any, __: str, event_dict: dict) -> dict:
    """structlog processor: ubaci correlation_id u svaku log liniju ako postoji."""
    cid = correlation_id_var.get()
    if cid is not None:
        event_dict["correlation_id"] = cid
    return event_dict


def configure_logging(level: str = "INFO", as_json: bool = True) -> None:
    """Podesi structlog. Pozvati jednom, na startu aplikacije."""
    log_level = getattr(logging, level.upper(), logging.INFO)

    processors: list[Any] = [
        structlog.contextvars.merge_contextvars,
        structlog.processors.add_log_level,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
        _add_correlation_id,
    ]
    # JSON u produkciji (mašinski čitljivo, ide u log agregatore);
    # u boji za lokalni razvoj (čitljivije oku).
    renderer = (
        structlog.processors.JSONRenderer()
        if as_json
        else structlog.dev.ConsoleRenderer(colors=True)
    )

    structlog.configure(
        processors=processors + [renderer],
        wrapper_class=structlog.make_filtering_bound_logger(log_level),
        logger_factory=structlog.PrintLoggerFactory(file=sys.stdout),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str | None = None):
    return structlog.get_logger(name) if name else structlog.get_logger()
