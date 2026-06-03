"""Konfiguracija aplikacije.

Sve podešavanje dolazi iz env varijabli, sa default-ima koji odgovaraju
docker-compose okruženju. Kad servis vrtiš lokalno (van Docker mreže),
override-uješ KAFKA_BOOTSTRAP_SERVERS na localhost:9092 i DATABASE_URL na
localhost:15432.

Zašto pydantic-settings, a ne os.getenv posvuda:
* Tipizovano je — int ostaje int, ne string.
* Validira se na startu — ako fali obavezna varijabla ili je pogrešnog
  tipa, servis odmah pukne sa jasnom porukom, umesto usred rada.
* Jedno mesto gde se vidi SVE što servis konfiguriše.
"""
from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",  # ignoriši nepoznate env varijable umesto da pukneš
    )

    # --- Aplikacija ---
    app_name: str = "order-api"

    # --- Kafka ---
    # Default je INTERNI listener — radi unutar docker-compose mreže.
    # Za lokalni razvoj: KAFKA_BOOTSTRAP_SERVERS=localhost:9092
    kafka_bootstrap_servers: str = Field(default="kafka:29092")
    orders_topic: str = "orders.created"
    kafka_client_id: str = "order-api"

    # --- Logging ---
    log_level: str = "INFO"
    log_json: bool = True

    # --- Outbox (PostgreSQL) ---
    # Standardni libpq URL. Unutar Docker mreže Postgres je na portu 5432
    # (host mapiranje 15432 je samo za pristup sa tvoje mašine).
    # Za lokalni razvoj: DATABASE_URL=postgresql://order_api:order_api@localhost:15432/orders
    database_url: str = "postgresql://order_api:order_api@postgres:5432/orders"
    db_pool_min_size: int = 1
    db_pool_max_size: int = 10

    # --- Dispatcher ---
    outbox_poll_interval_s: float = 0.5  # koliko često proverava nove redove
    outbox_batch_size: int = 100  # koliko redova po ciklusu
    outbox_max_attempts: int = 10  # posle ovoga red "parkiramo" za ručnu inspekciju


@lru_cache
def get_settings() -> Settings:
    """Settings se instancira jednom (lru_cache) i deli kroz aplikaciju."""
    return Settings()
