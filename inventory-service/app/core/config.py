"""Konfiguracija inventory servisa."""
from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    app_name: str = "inventory-service"

    # --- Kafka ---
    kafka_bootstrap_servers: str = Field(default="kafka:29092")
    orders_topic: str = "orders.created"
    consumer_group: str = "inventory-service"

    # --- Logging ---
    log_level: str = "INFO"
    log_json: bool = True

    # --- Ops HTTP server ---
    ops_port: int = 8001
    kafka_client_id: str = "inventory-service"

    # Manual commit → at-least-once. Objašnjeno u kafka_consumer.py.
    kafka_enable_auto_commit: bool = False
    # Gde consumer počinje kad prvi put vidi topic (nema sačuvani offset):
    # "earliest" = od početka topic-a, "latest" = samo nove poruke.
    kafka_auto_offset_reset: str = "earliest"

    # --- Domain ---
    # Početne zalihe. Format: "itemId:qty,itemId:qty,..."
    initial_stock: str = "item-1:10,item-2:5,item-3:100"

    # --- Dedup ---
    dedup_max_size: int = 10_000

    # --- DLQ + retry ---
    dlq_topic: str = "orders.created.dlq"
    max_processing_attempts: int = 3  # koliko puta probamo transient grešku pre DLQ
    retry_backoff_s: float = 0.5  # pauza između pokušaja


@lru_cache
def get_settings() -> Settings:
    return Settings()
