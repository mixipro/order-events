# order-events

Two independent services exchanging order events over Kafka. The point of this
project is **not** the business logic (it's deliberately trivial) — it's the
*integration*: what happens when the broker goes down, when a request arrives
twice, when a consumer restarts mid-batch. Those are the parts that decide
whether an event-driven system loses data in production, and they're what this
codebase is built around.

```
   HTTP                                   Kafka                       
  client ──▶ ┌───────────┐   outbox      ┌─────────────┐   consume   ┌──────────────────┐
             │ order-api │ ──(Postgres)─▶│ orders.     │ ──────────▶ │ inventory-service│
             │  (FastAPI)│   dispatcher  │  created    │             │   (poll loop)    │
             └───────────┘ ──▶ Kafka ───▶└─────────────┘             └──────────────────┘
                  │                              │                          │
              202 Accepted               orders.created.dlq          reserves / rejects /
            (before Kafka)              ◀── (poison messages) ───────  dedups / DLQs
```

A request is accepted and durably stored **before** it ever touches Kafka, then
relayed asynchronously. That single decision is what makes the system survive a
broker outage without dropping orders — see [Reliability](#reliability) below.

---

## Quick start

```bash
make up        # build + start everything (Postgres, Kafka, both services)
make demo      # fire a few orders through the system
make test      # run the full test suite (no Docker needed)
make logs      # tail order-api logs
make down      # stop everything
```

Once up:

| What               | Where                              |
|--------------------|------------------------------------|
| Order API          | `http://localhost:18000`           |
| API docs (OpenAPI) | `http://localhost:18000/docs`      |
| Live ops dashboard | open `dashboard.html` in a browser |
| order-api metrics  | `http://localhost:18000/metrics`   |
| inventory metrics  | `http://localhost:18001/metrics`   |

Send an order:

```bash
curl -X POST http://localhost:18000/orders \
  -H 'Content-Type: application/json' \
  -d '{"orderId":"ord-1","itemId":"item-1","quantity":2}'
```

`202 Accepted` means the order is durably persisted and will be delivered to
Kafka. Send the same `orderId` again and you get `200` with `"duplicate": true`
— the order is never processed twice (see [Idempotency](#idempotency-on-two-levels)).

---

## Why it's built this way

### The transactional outbox

The naive version of `order-api` would publish to Kafka directly in the request
handler. That has two failure modes:

1. **Broker down → order lost.** `produce()` fails, the client gets a 500, and
   the order is gone. The customer thinks they ordered; the system has no record.
2. **No idempotency.** A client retry (or a double-click) produces two events
   for the same order; downstream reserves stock twice.

Instead, the handler does one thing: **insert the event into a Postgres `outbox`
table and return 202.** A background dispatcher polls the table and relays rows
to Kafka, marking each as published only after the broker acknowledges it.

The consequences:

- **Kafka can be down** and the API still accepts orders. They sit in the outbox
  and get delivered when the broker recovers — with exponential backoff between
  retries. Nothing is lost.
- **The HTTP path is decoupled from broker latency.** A slow or briefly
  unavailable Kafka never blocks the client.
- **`order_id` is `UNIQUE`** in the outbox, so a duplicate order is rejected at
  the database level before any event is created.

The trade-off is honest: an extra Postgres dependency and *eventual*
(not instant) delivery to Kafka. For an order-intake system, durability beats
the few hundred milliseconds of latency.

### Idempotency, on two levels

Duplicates can arise on two different paths, so they're defended on two levels:

- **Producer side — `order_id UNIQUE`.** A repeated `POST /orders` with the same
  `orderId` never creates a second event. This is enforced by the outbox schema,
  not application code, so it holds even under concurrent requests.
- **Consumer side — `eventId` dedup.** Each event carries a unique `eventId`
  (distinct from `orderId`). The consumer keeps a bounded set of processed
  `eventId`s and skips any it has seen before — "have I processed *this message*
  already" — which covers at-least-once redelivery, a different failure path than
  a duplicate POST.

The two are not redundant: the first stops duplicate *orders*, the second stops
duplicate *processing* of the same event.

### At-least-once delivery, and what the consumer does with it

The consumer disables Kafka auto-commit and commits the offset **after**
processing each message. If it crashes mid-batch, the uncommitted messages are
redelivered on restart — nothing is silently skipped. The cost is possible
redelivery, which is exactly why consumer-side dedup exists.

The consumer classifies every message into one of a few outcomes, and the offset
handling follows from that:

- **Reserved / Rejected** — business outcomes. "Not enough stock" is a *valid
  result*, not an error: it's logged as rejected and the offset is committed.
- **Duplicate** — `eventId` already seen → skipped, offset committed.
- **Permanent error** — message can't be parsed or fails validation. Retrying
  would never help, so it goes straight to the **dead-letter queue**
  (`orders.created.dlq`) with diagnostic headers, then the offset is committed.
- **Transient error** — retried a few times with a short backoff; if it still
  fails, it's sent to the DLQ.

Every branch ends in a commit, so a single poison message can never block the
loop forever.

### Other deliberate choices

- **Kafka in KRaft mode** (no ZooKeeper) — simpler single-process broker, which
  is the direction Kafka itself is moving.
- **Two listeners** (`kafka:29092` internal, `localhost:9092` host) — the classic
  `advertised.listeners` problem in Docker: containers and host tools resolve the
  broker by different addresses.
- **`orderId` as the partition key** — all events for one order land on the same
  partition, preserving per-order ordering.
- **Tolerant reader on the consumer** (`extra="ignore"`), **strict contract on the
  API** (`extra="forbid"`) — be strict in what you send, liberal in what you
  accept. The API rejects unknown fields loudly (a typo is a 422, not a silent
  drop); the consumer survives the producer adding a field it doesn't know.
- **Correlation ID end-to-end** — generated or read from the `X-Correlation-Id`
  header, propagated through the Kafka payload, and re-bound on the consumer, so a
  single `grep` follows one order across both services' logs.
- **Config via `pydantic-settings`** — typed and validated at startup. A missing
  or malformed setting fails the process immediately with a clear message, instead
  of surfacing as a confusing error deep into a request.

---

## Reliability

What can go wrong, and what handles it:

| Failure mode                             | What happens                                                                | Mechanism                                   |
|------------------------------------------|-----------------------------------------------------------------------------|---------------------------------------------|
| Kafka is down when an order arrives      | API still returns 202; order waits in outbox; delivered on recovery         | Transactional outbox + retry dispatcher     |
| Same order submitted twice               | Second request returns `200 duplicate`; no second event                     | `order_id UNIQUE` constraint                |
| Consumer crashes mid-batch               | Uncommitted messages redelivered on restart                                 | Manual offset commit (at-least-once)        |
| Same event redelivered to consumer       | Reprocessing skipped; stock touched once                                    | `eventId` dedup set                         |
| Producer retries internally              | Broker dedups the retries                                                   | `enable.idempotence=true` (PID + sequence)  |
| Dispatcher keeps failing to publish      | Exponential backoff with jitter, capped at 60s; row parked after N attempts | `outbox.attempts` + `next_attempt_at`       |
| Unparseable / invalid message ("poison") | Routed to DLQ with diagnostics; loop continues                              | error classification → `orders.created.dlq` |
| Transient processing error on consumer   | Retried N times, then routed to DLQ                                         | in-process retry + DLQ                      |

The outage path is the headline. Stopping Kafka, posting an order (still 202),
watching the outbox row sit unpublished while attempts climb, then starting Kafka
and watching the dispatcher drain it automatically — that's the whole reliability
story in one demo. The dashboard visualises it live.

---

## Project layout

```
order-events/
├── docker-compose.yml          # Postgres + Kafka (KRaft) + both services
├── dashboard.html              # live ops monitor (vanilla JS, no build)
├── scripts/init.sql            # outbox table + partial index
├── schemas/                    # JSON Schemas for the event contracts
├── order-api/                  # FastAPI — accepts orders, owns the outbox
│   └── app/
│       ├── api/                # routes, middleware (correlation ID)
│       ├── domain/             # request + event models (the contracts)
│       ├── infrastructure/     # outbox (asyncpg), Kafka producer
│       ├── services/           # outbox dispatcher (background task)
│       └── core/               # config, structured logging, metrics
└── inventory-service/          # consumer — reserves stock
    └── app/
        ├── domain/             # inventory logic, consumed event model
        ├── infrastructure/     # Kafka consumer, DLQ producer, ops HTTP server
        ├── services/           # order processor, dedup
        └── core/               # config, logging, metrics
```

Both services follow the same layering: `domain` (pure logic, no I/O) →
`services` (orchestration) → `infrastructure` (Kafka, DB) → `api`/entrypoint.
The domain layer has no idea Kafka exists, which is exactly why it's the easiest
part to test.

The project is a uv workspace with both services as members, sharing one lockfile
but each with its own dependencies and Dockerfile.

---

## Testing

```bash
make test
```

~49 tests, **no Kafka, no Postgres, no Docker** — they run in well under a second,
which means they run on any CI without infrastructure.

The interesting ones are the reliability tests. Rather than spinning up a broker,
they exercise the failure paths directly:

- A `FakeProducer(fail=True)` makes the dispatcher record the failure and schedule
  a retry instead of marking the row published. This is the **outage path as a
  unit test** — no need to stop a real Kafka to prove backoff works.
- An `InMemoryOutbox` with the same interface as the real one proves the
  idempotency constraint and the dispatch loop, without a database.
- The consumer's `OrderProcessor` is tested with a fake Kafka message to prove
  the **outcome classification**: reserved, rejected (a valid business outcome,
  *not* an error), duplicate-skipped, and permanent-error → DLQ. The dedup set has
  its own LRU/bounded-eviction tests.

Layers covered: domain logic (stock reservation, parsing, tolerant reader), the
event/contract models, the dispatcher (backoff, idempotency, success, failure,
recovery), the consumer's classification and dedup, and the HTTP endpoint
(status codes, duplicate handling) via FastAPI's `TestClient`.

---

## Assumptions & limitations

Stated explicitly, because knowing the edges matters more than pretending there
aren't any:

- **Inventory is in-memory.** The task allows this. State resets on restart;
  Kafka offsets are durable, so messages aren't reprocessed, but stock counts
  start fresh. In production this would be a row-locked table or a dedicated
  inventory store.
- **The consumer dedup set is in-memory and bounded.** It holds the most recent N
  `eventId`s and resets on restart — consistent with the in-memory inventory. In
  production this would be Redis or a database with a TTL, shared across consumer
  instances.
- **Single-broker Kafka, replication factor 1.** Fine for a local demo; a real
  deployment needs a multi-broker cluster with RF ≥ 3.
- **Ports are remapped** (`18000`/`18001`/`15432`) to avoid colliding with other
  local services; inside the Docker network the standard ports are used.

---

## Tech

Python 3.12 · FastAPI · confluent-kafka · asyncpg · PostgreSQL 16 ·
Apache Kafka 3.8 (KRaft) · structlog · Prometheus client · uv · pytest · Docker Compose