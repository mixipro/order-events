-- Outbox tabela za order-api.
-- Postgres image automatski izvršava sve .sql iz /docker-entrypoint-initdb.d/
-- pri PRVOM pokretanju (na praznoj bazi).

CREATE TABLE IF NOT EXISTS outbox (
    id              BIGSERIAL PRIMARY KEY,

    -- Poslovni ID porudžbine. UNIQUE → API-level idempotentnost:
    -- ista porudžbina ne može da uđe dvaput (rešava DUP-001 scenario).
    order_id        TEXT NOT NULL UNIQUE,

    -- eventId iz payload-a (UUID). Za dijagnostiku i consumer dedup.
    event_id        TEXT NOT NULL,

    topic           TEXT NOT NULL,

    -- Kafka partition key (= orderId) → redosled po porudžbini.
    partition_key   TEXT NOT NULL,

    -- Ceo event kao JSON.
    payload         JSONB NOT NULL,

    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),

    -- NULL dok nije objavljeno; postavi se na potvrdu od Kafke.
    published_at    TIMESTAMPTZ,

    -- Broj pokušaja objave (za retry/backoff).
    attempts        INTEGER NOT NULL DEFAULT 0,

    -- Kad sme sledeći pokušaj (exponential backoff).
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    last_error      TEXT
);

-- Partial index: dispatcher traži samo NEobjavljene redove koji su "dospeli".
-- Partial (WHERE published_at IS NULL) znači da index ostaje mali i brz
-- bez obzira koliko objavljenih redova ima u tabeli.
CREATE INDEX IF NOT EXISTS ix_outbox_pending
    ON outbox (next_attempt_at)
    WHERE published_at IS NULL;