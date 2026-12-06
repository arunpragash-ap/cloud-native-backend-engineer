# Multi-warehouse fulfillment platform

## Run the foundation locally

The API uses host port 8000 by default. If it is occupied, run `export API_PORT=18080` in the same shell before starting Compose.

```sh
cp .env.example .env
docker compose up -d --build --wait api worker publisher scheduler
curl -fsS "http://127.0.0.1:${API_PORT:-8000}/readyz"
docker compose run --rm --no-deps -v ./tests:/srv/tests:ro api python -m tests.smoke
docker compose logs worker
docker compose down
```

The smoke check sends a correlated HTTP request through the API middleware in a test process. The live worker commits its receipt in PostgreSQL before acknowledging the RabbitMQ delivery. Match the printed correlation ID to the worker log. API docs are available at `/docs` on the selected host port. Each background service serves an internal health check on port 9100.

The bootstrap script provisions separate migration and runtime roles when the database volume is first initialized. The migration job applies numbered SQL files in a transaction before application startup. The publisher and scheduler currently exercise their dependencies and heartbeat. Their business jobs belong to later tasks. See the [architecture](docs/architecture.md).
