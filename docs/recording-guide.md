# Interview walkthrough

Use a disposable Compose project. The demo overlay runs the standard worker inside its container with an opt-in hook scoped to one order correlation ID. The base worker command does not load the hook.

```sh
export COMPOSE_FILE=compose.yaml:tests/compose.demo.yaml
export COMPOSE_PROJECT_NAME=fulfillment-recording API_PORT=18081
docker compose up -d --build --wait api worker publisher scheduler
docker compose run --rm --no-deps migrate python -m app.seed --small
bash tests/demo_crashes.sh
docker compose run --rm --no-deps migrate python -m app.seed
docker compose exec -T api python -m tests.seed_coverage
docker compose exec -T api python -m tests.submission_walkthrough
docker compose down -v
```

1. Open the [architecture and event flows](architecture.md). Show how the API commits to PostgreSQL and how the publisher, RabbitMQ, workers and scheduler advance an order.
2. Open Swagger at `http://localhost:18081/docs`. Use the [sample requests](../examples/fulfillment.http) to show tenant isolation, order ingestion, an idempotent replay and a signed callback.
3. Show the pre-commit crash first. The worker pauses after changing inventory in its transaction. The committed view still shows five available and none reserved. Kill the worker container, start its replacement and show the broker redelivery and one committed reservation.
4. Repeat with the post-commit hook. The paused worker has already committed three available and two reserved. The replacement sees the same message ID and redelivery flag. One hold, ledger movement, consumer receipt and result event remain.
5. Open the partial-fulfillment fixture. Show the delivered leg, failed leg and refund for only the failed leg’s amount. Finish with the load results, replica and connection limits, and [Decisions](../README.md#decisions).
