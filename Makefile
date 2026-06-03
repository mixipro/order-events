# order-events — common tasks
# Usage: make <target>

API := http://localhost:18000

.PHONY: help up down clean build rebuild ps logs logs-inv test demo psql topics

help:  ## show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
		| awk 'BEGIN{FS=":.*?## "}{printf "  \033[36m%-12s\033[0m %s\n", $$1, $$2}'

up:  ## build + start the whole stack
	docker compose up -d --build

down:  ## stop the stack (keeps data)
	docker compose down

clean:  ## stop the stack and wipe volumes (fresh DB + Kafka)
	docker compose down -v

build:  ## build images without starting
	docker compose build

rebuild:  ## rebuild + restart just the app services
	docker compose up -d --build order-api inventory-service

ps:  ## show container status
	docker compose ps

logs:  ## tail order-api logs
	docker compose logs -f order-api

logs-inv:  ## tail inventory-service logs
	docker compose logs -f inventory-service

test:  ## run the full test suite (no Docker needed)
	cd order-api && uv run --active pytest -q
	cd inventory-service && uv run --active pytest -q

demo:  ## fire a few orders through the system
	@echo "→ normal order"
	@curl -s -X POST $(API)/orders -H 'Content-Type: application/json' \
		-d '{"orderId":"demo-1","itemId":"item-1","quantity":2}'; echo
	@echo "→ same order again (idempotency → 200 duplicate)"
	@curl -s -X POST $(API)/orders -H 'Content-Type: application/json' \
		-d '{"orderId":"demo-1","itemId":"item-1","quantity":2}'; echo
	@echo "→ invalid (unknown field → 422)"
	@curl -s -X POST $(API)/orders -H 'Content-Type: application/json' \
		-d '{"orderId":"demo-2","itemId":"item-1","quantity":1,"hack":true}'; echo
	@echo "→ outbox stats"
	@curl -s $(API)/outbox/stats; echo

psql:  ## open a psql shell on the orders DB
	docker compose exec postgres psql -U order_api -d orders

topics:  ## list Kafka topics
	docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
		--bootstrap-server kafka:29092 --list