# Multi-warehouse fulfillment platform

## Run the foundation locally

From a checkout with Docker Compose v2, run:

```sh
cp .env.example .env
docker compose up -d --build --wait api worker publisher scheduler
curl -fsS http://localhost:8000/readyz
docker compose run --rm --no-deps -v ./tests:/srv/tests:ro api python -m tests.smoke
docker compose logs worker
docker compose down
```

The smoke check sends a correlated HTTP request through the API middleware in a test process. The live worker commits its receipt in PostgreSQL before acknowledging the RabbitMQ delivery. Match the printed correlation ID to the worker log. API docs are available at `http://localhost:8000/docs`. Each background service serves an internal health check on port 9100.

The bootstrap script provisions separate migration and runtime roles when the database volume is first initialized. The migration job applies numbered SQL files in a transaction before application startup. The publisher and scheduler currently exercise their dependencies and heartbeat. Their business jobs belong to later tasks. See the [architecture](docs/architecture.md).
