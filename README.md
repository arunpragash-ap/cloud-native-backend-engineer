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

## Demo authentication

With Compose running, execute `docker compose run --rm --no-deps migrate python -m app.seed`. It installs local demo identities and prints the organization and warehouse UUIDs. Re-running preserves existing credentials and assignments. Reserve this seed command for local development and CI.

| Role | Demo credential | Access |
|---|---|---|
| Super Admin | Username `super` | All organizations and warehouses |
| Organization Admin | Username `admin` | North organization and its warehouses |
| Warehouse Manager | Username `manager` | North organization and assigned warehouse north-a |
| API Client | Header `X-API-Key: local-demo-north-key` | North organization and warehouse reads |

For human users, POST `{"username":"manager","password":"local-interview-only"}` to `/auth/login`. All three demo users share this local password. Send the returned token as `Authorization: Bearer <token>` for up to 15 minutes. Use `GET /auth/me` to inspect the authenticated identity. Each request resolves the current role and organization from PostgreSQL. Human passwords use Argon2id and the API stores a SHA-256 digest of each client key.

Use the printed IDs with `GET /organizations/{org_id}` and `GET /organizations/{org_id}/warehouses/{warehouse_id}`. Authorized human users may PATCH the warehouse with `{"status":"offline"}` or `{"status":"active"}`. Swagger UI documents both authentication schemes. Order lifecycle transitions will be wired to authorization when their endpoints are introduced.
