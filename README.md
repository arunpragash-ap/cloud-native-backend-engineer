# Multi-warehouse fulfillment platform

## Run locally

The API uses host port 8000 by default. If it is occupied, run `export API_PORT=18080` in the same shell before starting Compose.

```sh
cp .env.example .env
docker compose up -d --build --wait api worker publisher scheduler
docker compose run --rm --no-deps migrate python -m app.seed
curl -fsS "http://127.0.0.1:${API_PORT:-8000}/readyz"
```

Open `http://localhost:8000/docs` (or your selected port) for Swagger UI. The [sample requests](examples/fulfillment.http) cover login, inventory, ingestion, replay and signed webhooks. The [walkthrough commands](docs/recording-guide.md) reproduce both worker crashes and compensation. Each background service serves an internal health check on port 9100.

The bootstrap script provisions separate migration and runtime roles when the database volume is first initialized. The migration job applies numbered SQL files in a transaction before application startup. The publisher forwards committed outbox rows. Schedulers claim due work from PostgreSQL. See the [architecture](docs/architecture.md).

## Demo authentication

The seed installs local identities and prints organization and warehouse IDs. It adds 1,000 orders across North, South and West plus named examples for each lifecycle state, expiry, pending refunds and replay. The publisher and workers process the bulk orders asynchronously. Re-running the seed preserves existing orders, credentials, assignments and stock adjustments. Add `--small` to create only the fast development fixtures.

| Role | Demo credential | Access |
|---|---|---|
| Super Admin | Username `super` | All organizations and warehouses |
| Organization Admin | Username `admin` | North organization and its warehouses |
| Warehouse Manager | Username `manager` | North organization and assigned warehouse north-a |
| API Client | Header `X-API-Key: local-demo-north-key` | North organization and warehouse reads |
| Organization Admin | Username `south-admin` | South organization and its warehouses |
| API Client | Header `X-API-Key: local-demo-south-key` | South organization and warehouse reads |

For human users, POST `{"username":"manager","password":"local-interview-only"}` to `/auth/login`. All demo human users share this local password. Send the returned token as `Authorization: Bearer <token>` for up to 15 minutes. Use `GET /auth/me` to inspect the authenticated identity. Each request resolves the current role and organization from PostgreSQL. Human passwords use Argon2id and the API stores a SHA-256 digest of each client key.

Use the printed IDs with `GET /organizations/{org_id}` and `GET /organizations/{org_id}/warehouses/{warehouse_id}`. Authorized human users may PATCH the warehouse with `{"status":"offline"}` or `{"status":"active"}`. Swagger UI documents both authentication schemes. Order transitions enforce both the lifecycle state and the actor’s permissions.

## Decisions

- Reserve inventory before payment. Unpaid holds can expire safely, while a late capture triggers a refund. The original capture stays linked when a paid order needs another warehouse.
- Use PostgreSQL transactions for balance, ledger, receipt and outbox writes. RabbitMQ delivers at least once. Consumers check durable state and receipt IDs before applying effects.
- Keep events small and versioned. Store channel prices in minor units on ingestion so allocations and refunds use the original amounts.
- Use Swagger UI as the review interface. A separate frontend was skipped to focus the submission on distributed processing and failure recovery.
- Use simulated providers and a local Compose stack for the reproducible demo. The AWS design is documented separately.

## Authentication decisions

- Compose generates a 256-bit signing key once in a dedicated volume. The API mounts the key ring read-only and loads it at startup. Restarting replicas preserves issued tokens. Upgrading from the database signer requires one fresh login per user. Coordinate the migration and API restart because the migration removes the legacy table.
- For deployment, inject the key ring into the API as `JWT_KEYRING` from AWS Secrets Manager, or mount a secret file and set `JWT_KEYRING_FILE`. Its JSON shape is `{"active":"v2","keys":{"v2":"<base64 of 32 random bytes>"}}`. Each token carries its signing key ID. To rotate, deploy the new verification key to every replica, deploy the new active ID, then retire the old key after 15 minutes from the last issuance with it. Restart replicas at each stage to reload the ring.
- Each API process runs at most two concurrent Argon2id verifications. The current 64 MiB cost budgets approximately 128 MiB for concurrent password hashing per process. Redis admits 15 attempts per username and 60 per peer IP per 60-second window across replicas. Invalid credentials count toward both limits. Behind a proxy, configure the ASGI server to trust forwarded addresses only from that proxy.
- API routes use the shared role-to-action matrix for permission checks, followed by tenant and warehouse assignment checks on the requested resource. The runtime database role cannot delete organizations or warehouses.
- For a new non-demo client, run `docker compose run --rm --no-deps migrate python -m app.issue_key <organization-uuid>` in a private terminal. It prints the generated key once and stores its SHA-256 digest. Keys use the `ful_` prefix and 32 random bytes. The fixed demo keys above are local interview fixtures.

## Warehouse inventory

The demo seed creates 3 organizations, 10 warehouses and 100 products with SKUs. The named pending and payment-confirmed orders hold an intentionally interrupted delivery that a reviewer can replay. The refund-pending example waits for replay or a later reconciliation sweep. Each warehouse has its own location, service regions, priority and stock balances. Re-running the seed preserves adjustments and records opening stock once.

Use `GET /organizations/{org_id}/skus` to find a SKU ID. Read its balance at `/organizations/{org_id}/warehouses/{warehouse_id}/inventory/{sku_id}`. POST `{"delta":-2,"reason":"Cycle count"}` to the balance URL plus `/adjustments`. The response includes a movement ID and the committed balance. Read the audit history at `/movements`. Organization admins and super admins can add warehouses and create products with one or more SKU codes. Warehouse managers can adjust their assigned stock. API clients have read access.

**Decisions.** PostgreSQL derives available stock from on-hand and reserved quantities. A conditional row update serializes competing adjustments. A movement and its balance change commit together. Runtime permissions keep prior movements append-only. The per-username login limit bounds guessing across IP addresses. Repeated attempts against a known username can also temporarily block a legitimate login for the remainder of the 60-second window.

Supply an `Idempotency-Key` header (1–128 characters) when retrying a stock adjustment. A successful key belongs to its organization. Reusing it with the same warehouse, SKU, delta and reason returns the original movement ID and balances, even after later movements. Changing those inputs returns 409. Failed attempts leave the key available. Without the header each submission is a separate adjustment.

List recorded stock using `GET /organizations/{org_id}/warehouses/{warehouse_id}/inventory?limit=50`. Pass the last returned `sku_id` as `after` for the next page. New adjustment movements include the original request correlation ID and resulting balances. Older movements retain their historical deltas and may have null audit fields.

**Decisions.** Application transactions own balance and ledger writes. Direct SQL using runtime credentials can bypass that convention. Reconciliation compares ledger deltas with balances. Ingestion records the sales channel’s unit price and currency for allocation and refunds.

## Order ingestion

Submit to `POST /organizations/{org_id}/orders?channel=storefront` or use `channel=marketplace`. Authenticate as an API Client, Organization Admin or Super Admin. Example body using a SKU ID returned by the catalog:

```json
{
  "external_order_id": "demo-sale-42",
  "delivery_region": "central",
  "currency": "USD",
  "lines": [
    {"sku_id": "25a82864-a319-58af-b28c-a943ebedb1e6", "quantity": 2, "unit_price_minor": 1250}
  ]
}
```

The example uses a seeded North SKU. For another tenant, use a SKU from its catalog. The channel supplies integer unit prices in minor units and one currency (USD, EUR or INR). The creation receipt returns the order ID and initial pending status. Read current status, immutable line prices and total at `GET /organizations/{org_id}/orders/{order_id}`. The order, lines and version-one `OrderCreated` outbox event commit together. The publisher leases committed rows and forwards them to RabbitMQ.

**Decisions.** Only successful commits reserve an idempotency key for adjustments and orders. A rolled-back request may reuse its key with corrected input. A replay returns the original 201 receipt and the header `Idempotent-Replayed: true`. The first successful response omits that header. For orders, the optional request key is scoped by organization and channel and bound to a SHA-256 hash of the validated payload, including prices. Region case, JSON property order and line ordering are normalized. Changed payloads return 409. External order IDs are independently unique within the same scope, so re-submission with a new or absent key returns 409. The seed submits the same keyed fixture twice in each channel.

**Channel identity.** In the interview demo, an API key identifies an organization. An authorized caller selects either simulated sales channel on each submission. The channel label is caller-supplied and does not authenticate a particular sales system. A replay always returns the original `pending` creation receipt, even after fulfillment progresses. Use the order detail endpoint for its current state.

Migration 007 validates existing order statuses. If a development database contains an experimental value, inspect the affected orders and correct their status from their history before retrying the migration. The database checks the nine allowed values; each lifecycle handler must also enforce the permitted transition and actor.

## Outbox and event delivery

Order events carry identifiers and small versioned facts. Consumers read durable order state and check prerequisites. The audit worker converts OrderCreated v1 (`channel`) and v2 (`sales_channel`) to the same receipt shape. The reservation worker consumes OrderCreated and reserves all lines across an eligible allocation. A failed allocation records a reason and leaves stock untouched. Each event advances the aggregate version in the business transaction. Commands carry a stable business key and target exactly one queue. Global maintenance commands can omit tenant and order; the database deduplicates NULL tenant keys too.

Publishers lease work using SKIP LOCKED and mark a routed message published after confirmation. A crash in between can duplicate delivery. The audit consumer records each message once in its database transaction. Each consumer has separate retry and deferral queues per delay step (1, 4 and 16 seconds), each with a fixed TTL and a dead-letter route directly back to that consumer. Deferrals have their own count and 120-second age budget. Exhaustion records prerequisite_missing. Daily retention deletes confirmed rows older than seven days; pending work stays available. See the [AWS cost decision and IAM setup](infra/aws/README.md).

Workers try each delivery once, then retry after 1, 4 and 16 seconds. The handler deadline is 20 seconds. Each replica defaults to four concurrent handlers and a prefetch of one per queue. On shutdown it cancels its subscriptions and drains work already running. The broker can redeliver if the worker dies before acknowledgement.

Organization and super admins can list failures with `GET /organizations/{org_id}/failed-jobs` and enqueue a replay with `POST /organizations/{org_id}/failed-jobs/{job_id}/replay`. Eligible failures can usually be replayed for seven days. Operators can still replay a refund amount mismatch while the matching refund needs attention, or a scheduled job failure after its automatic budget is exhausted while the matching stage is still open. Repair the cause before replaying. A replay preserves the original message ID, resets the retry budget and goes directly to the original queue. Repeating the same replay request returns 202 for the existing request. The audit row and replay command commit together. The North demo includes a failure record for an already-processed audit event, so replaying it demonstrates deduplication.

The publisher waits for RabbitMQ and its channels to recover during an outage. Transport failures release the lease without consuming the row’s attempt budget. Serialization failures and unroutable messages park the row in PostgreSQL after four attempts and log `outbox_publish_parked`. After repairing the cause, a super admin can call `POST /outbox/{event_id}/republish` using the logged event ID. The API records who requested republishing and keeps the original event ID. A parked order event holds back later versions of that order. Commands and other orders can still publish.

Super admins can inspect failures across all organizations with `GET /failed-jobs`, including maintenance failures and quarantined messages with no organization. The replay API is tenant-scoped. Maintenance and quarantined failures are visible for diagnosis and cannot be replayed through it.


## Reservation crash recovery

The reservation worker locks the order, then eligible warehouses and inventory rows in deterministic order. The receipt, stock balances, holds, movement ledger, order status and result event share one PostgreSQL transaction. The worker acknowledges RabbitMQ after commit. Reprocessing an order that has already advanced leaves its committed reservation intact.

The Compose CI workflow kills a worker after the first leg of a split and verifies rollback. It also kills a worker before the order transition and again in a separate run after commit but before acknowledgement. A second worker confirms broker redelivery. Both single-warehouse runs start with five units and finish with three available, two reserved, one reservation and one movement.

## Allocation rules

An organization admin can set `allow_split`, `max_legs` (1–4), and `region_fallback` with `PUT /organizations/{org_id}/allocation-rules`. Defaults are splitting enabled, three legs, and fallback disabled. The planner tries the requested region first and prefers a single warehouse. Splits consume stock in priority order with warehouse ID as the tie breaker. Within the eligible region set, the planner checks every single-site option and searches split combinations among the 12 highest-priority warehouses with useful stock. It ranks splits by fewest legs and then priority. A viable split outside that candidate limit can require adjusting warehouse priorities. Opt-in fallback adds active warehouses outside the requested region when the local plan cannot fill the order.

Order details expose each warehouse leg, its amount in minor units, and its allocation attempt version. A new attempt needs the current order version and a pending order with no active or committed holds. Released holds remain as history. Failed allocation records `unsupported_region`, `no_active_warehouse`, or `insufficient_stock`.

Start the publisher and worker before seeding and wait for their asynchronous processing before inspecting demo orders. On a fresh database, `demo-split-001` allocates four units of `DEMO-SPLIT` across North A and North B at 2500 USD minor units per leg. Only those two warehouses carry this SKU.

## Simulated payment and expiry

The Compose demo enables optional `payment_scenario` overrides with `DEMO_PAYMENT_SCENARIOS=true`. Set it to `false` to disable them in Compose. Outside Compose, the setting defaults to disabled, and the fake provider uses `success`. Use `fail` to decline immediately, `delay` to capture after five seconds, `outage` to fail twice and capture on the third attempt, or `timeout` to leave payment unanswered. Keep the scheduler, publisher and worker running for delayed results and expiry. Active holds expire after fifteen minutes by default. The demo seed also includes a two-second timeout fixture and a delayed capture.

Payment and expiry lock the same order and check its persisted allocation attempt. Event version changes alone do not invalidate the hold. Capture commits the active holds and emits `PaymentConfirmed`. Decline or expiry releases stock and writes the release to the movement ledger. The payment simulator records a late capture as one refund for the original amount using the provider reference as the idempotency key. The expiry migration backfills existing active holds from their original creation time.

## Shipment legs and signed callbacks

Payment confirmation creates one shipment per allocated warehouse. The first dispatch marks the order shipped and consumes stock for that leg. The order reaches delivered after every leg reports delivery. Shipment creation writes one simulated notification per leg. Order details show each leg's provider reference and current status. The demo seed includes automatically delivered and waiting shipments. The delay fixture stays in flight for five seconds after dispatch. Dispatch a timeout leg manually to keep it in flight until a signed delivery callback arrives.

The Compose demo enables `DEMO_SHIPPING_SCENARIOS`. The fake provider supports immediate success, decline before dispatch (`fail`), delayed dispatch and delivery (`delay`), no response (`timeout`), and recovery from a transient outage (`outage`). Permanent leg failures trigger compensation. Authorized warehouse operators and admins can dispatch eligible legs through the authenticated order endpoint.

Callback endpoints `POST /webhooks/payment` and `POST /webhooks/shipping` use `X-Webhook-Timestamp` and `X-Webhook-Signature`. The timestamp is Unix seconds and must be within five minutes of server time. The signature is HMAC-SHA256 of the timestamp, a dot, and the raw request body using the corresponding provider key. The JSON body carries `event_id`, `provider_ref`, and `status`, with optional `org_id`. The server derives separate provider keys from the deployment's random webhook signing key. For deployments outside Compose, inject a hex-encoded key of at least 32 bytes as `WEBHOOK_SIGNING_KEY` or generate the signing volume with `python -m app.signing`. Duplicate event IDs return a replay response, and contradictory reuse returns 409.

Sign a demo callback inside the API container. The command prints a ready-to-run curl request without printing the signing key. Replace the UUIDs with a fresh event ID and the shipment's provider reference. Use `--base-url` if Compose exposes the API on a different port.

```bash
docker compose exec -T api python -m app.webhooks sign shipping \
  '{"event_id":"00000000-0000-4000-8000-000000000001","provider_ref":"00000000-0000-4000-8000-000000000002","status":"delivered"}'
```

Warehouse managers can dispatch only shipments from their assigned warehouses. Organization and super admins can cancel eligible orders with `POST /organizations/{org_id}/orders/{order_id}/cancel`. Dispatch and cancellation serialize on the order. Undispatched legs release committed holds and void labels on cancellation or permanent failure. Dispatched legs retain their physical stock deduction. Once all remaining legs finish, order details report partial delivery or failure and the applicable refund.

A paid order whose warehouse goes offline before dispatch can move to a new allocation with committed holds and no expiry. The original capture remains linked to the order. Refund operations progress from pending to refunded, and a worker restart reconciles against the fake provider's stable capture reference. The `demo-partial-001` fixture creates a partially fulfilled order with an asynchronous refund.


## Scheduled jobs

The scheduler checks for expired unpaid holds, delayed payment results and due shipment status updates every second. It queues each occurrence in the same transaction as its claim using `FOR UPDATE SKIP LOCKED`, so a scheduler that dies mid-claim leaves the work available for another replica. Run two schedulers locally with `docker compose up -d --scale scheduler=2 scheduler`.

A sweep runs every minute. It resends stale refunds using the original provider reference. Refund checks back off from two minutes to a one-hour maximum. A provider amount mismatch leaves the refund visible as `needs_attention` and stops automatic resends. After repairing the cause, an administrator can replay the failed job. The sweep also restores overdue expiry, delayed-payment and automatic shipment occurrences after five minutes when no matching command is waiting to publish. Each stage permits six automatic redrives. Backoff grows to an hour, then the job waits for operator repair and replay. It settles failed legs and rechecks processing orders with an offline warehouse and an undispatched shipment at least a minute old. An eligible paid order is reallocated using committed holds, or compensated if no replacement can fill it. The `demo-reconciliation-refund` fixture simulates a missing refund delivery and is refunded by the sweep.

The sweep compares stock movement deltas with inventory balances in one PostgreSQL snapshot. Differences appear in structured `inventory_reconciliation_drift` logs and in `fulfillment.inventory_reconciliation_findings`. The sweep leaves the ledger and balances untouched. Daily retention removes only confirmed outbox rows older than seven days. Consumer and webhook receipts are kept indefinitely in this demo, so replay within the seven-day window still deduplicates and the audit consumer can follow older orders.


## Telemetry and request security

Run the optional telemetry services and traced application with:

```sh
docker compose -f compose.yaml -f compose.telemetry.yaml up -d --build
```

Prometheus is bound to `127.0.0.1:9090` by default. It discovers API, worker, publisher and scheduler replicas separately and scrapes RabbitMQ per-queue metrics. The OpenTelemetry Collector receives OTLP traces and prints them to its local logs. Filter `docker compose -f compose.yaml -f compose.telemetry.yaml logs otel-collector` by trace ID to follow the API request, outbox publish and worker. The API accepts W3C trace context and stores the outgoing trace parent with the outbox row. Correlated application logs include the trace ID while payloads and credentials stay out of spans and metrics.

| Signal | PromQL example |
| --- | --- |
| Queue depth | `sum by (queue) (rabbitmq_queue_messages)` |
| API p95 | `histogram_quantile(0.95, sum by (le) (rate(fulfillment_http_duration_seconds_bucket[5m])))` |
| API server error rate | `sum(rate(fulfillment_http_duration_seconds_count{status=~"5.."}[5m]))` |
| Completed jobs/sec per worker | `sum by (instance) (rate(fulfillment_worker_job_duration_seconds_count{outcome="processed"}[5m]))` |
| Pending and oldest unpublished outbox row | `max(fulfillment_outbox_pending)`, `max(fulfillment_outbox_oldest_pending_seconds)` |
| Scheduler claim lag p95 | `histogram_quantile(0.95, sum by (le, exported_job) (rate(fulfillment_scheduler_claim_lag_seconds_bucket[5m])))` |

The pending outbox gauge includes leased rows and excludes parked rows. Use `max` across replicas because they sample the same PostgreSQL data. Prometheus Alerts covers parked and blocked outbox rows, refunds needing attention, exhausted scheduled redrives, and recently stored dead letters. The dead-letter alert tracks live failures from the past hour and excludes seeded examples. The archive count and oldest age remain available as metrics. Find the event ID in the publisher's `outbox_publish_parked` log, repair the cause such as a missing RabbitMQ binding, and call `POST /outbox/{event_id}/republish` with a super-admin token. Subsequent versions resume after the broker confirms publication of the predecessor.

Compose injects `REDIS_PASSWORD` into the API and Redis and uses `requirepass`. The value in `.env.example` is for the local demo. Login limits are shared through Redis across API replicas. The API rejects bodies larger than `MAX_REQUEST_BYTES` (64 KiB by default), including chunked webhooks, before signature or JSON validation. Configure browser access with the comma-separated `CORS_ALLOWED_ORIGINS` allowlist. Swagger uses the API's origin.


## Replica demo and load testing

Run nginx, two API replicas and two workers on a disposable Compose project. Nginx publishes the review endpoint and reserves `172.30.14.2` as its trusted forwarding address. It overwrites incoming forwarding headers, and Uvicorn trusts only that address. The gateway blocks `/metrics`. Prometheus can still scrape each API internally when the telemetry overlay is included.

```sh
export COMPOSE_FILE=compose.yaml:compose.replicas.yaml:tests/compose.ci.yaml
export COMPOSE_PROJECT_NAME=fulfillment-load API_PORT=18080
docker compose up -d --build --wait --scale api=2 --scale worker=2 api worker publisher scheduler nginx
docker compose run --rm --no-deps migrate python -m app.seed --small
docker compose run --rm --no-deps migrate python -m tests.load_test normal --orders 1000 --concurrency 24
docker compose run --rm --no-deps migrate python -m tests.load_test scarce --orders 300 --concurrency 24 --stock 50
docker compose down -v
```

A workload creates its own single-warehouse SKU and records opening stock in the ledger. Every order is submitted through nginx. The commands report HTTP and reservation latency, approximate broker-to-consumer lag, intake rate, reservation throughput, time to drain, terminal statuses and ledger totals. The load fixture is saved in the disposable database for post-run inspection until teardown.

API, worker, publisher and scheduler replicas keep coordination state in PostgreSQL, RabbitMQ or Redis. Scale the API by request rate and latency. Scale workers by broker depth and oldest-job age. Each application process has a PostgreSQL pool capped at four connections and each worker has four handler slots by default. The two-API, two-worker, one-publisher, one-scheduler layout therefore caps application pools at 24 connections. Reserve headroom for migrations, diagnostics and failure recovery. Configure pool sizes or a transaction pooler before adding enough replicas to approach the database connection limit. See [architecture](docs/architecture.md).

### Measured results

The two workloads ran consecutively on December 7, 2026 in a Colima Linux ARM64 VM with 2 vCPUs, 3.81 GiB RAM and Docker Compose 5.8.1. The stack ran PostgreSQL 16, Redis 7, RabbitMQ 4, nginx 1.28, two API replicas, two workers, one publisher and one scheduler. The client ran in the same VM. The run used 24 concurrent requests, the default pool and worker settings, simulated providers, and no optional trace export. A temporary local TCP probe handled slow RabbitMQ startup.

| Metric | Normal stock | Scarce SKU |
| --- | ---: | ---: |
| Orders submitted | 1,000 | 300 |
| Opening stock | 1,000 | 50 |
| Intake rate | 138.77 req/s | 141.31 req/s |
| HTTP p95 | 582 ms | 443 ms |
| Submission-to-reservation p95 | 6,350 ms | 1,691 ms |
| Outbox-to-broker p95 | 6,339 ms | 1,690 ms |
| Broker-to-reservation-worker p95 | 181 ms | 191 ms |
| Reservation jobs/sec over the full run | 20.51 | 35.96 |
| Drain after final HTTP response | 41.55 s | 6.22 s |
| Delivered | 1,000 | 50 |
| Insufficient stock | 0 | 250 |
| HTTP or transport errors | 0 | 0 |
| Outbox and operator metric queries p95 after drain | 6.67 ms | 3.17 ms |
| Reconciliation SQL p95 after drain | 14.82 ms | 5.03 ms |

All requests returned 201. The scarce orders that could not reserve stock later ended in `failed/insufficient_stock`. Each order had one reservation receipt. Both runs drained with zero reserved stock, and ledger totals matched inventory. The normal and scarce SKUs recorded 2,001 and 101 movements respectively, including opening stock.

The measured delay concentrated in the single publisher's outbox backlog. The 1,000-order burst submitted work substantially faster than the full pipeline drained it. A second publisher is expected to reduce publication wait. These runs measured one publisher. Broker-to-worker lag is approximate because a worker can receive a message before the publisher records broker confirmation in PostgreSQL. The query timings are 20 samples on retained data after drain and exclude active backlog and lock contention. The workload uses one SKU at one warehouse, immediate fake payment and shipment operations, one database and one broker on a shared VM. It does not establish sustained throughput or multi-AZ capacity.


### Gateway stability recheck

The committed Compose configuration uses a TCP connect to RabbitMQ’s AMQP listener. Nginx retires idle upstream connections after four seconds, before Uvicorn’s five-second timeout, and allows three failures before marking an upstream unavailable. When a database pool wait expires, the API returns 503 with `Retry-After: 1`. The benchmark fails on any 502 or other unsuccessful submission.

On the hosted replica run with these settings, all 1,000 normal orders and all 300 scarce orders returned 201, with no HTTP or transport errors. The normal orders all delivered. The scarce run delivered 50 and recorded 250 stock rejections. At the same concurrency on the 2-vCPU local VM, a separate normal run returned 974 HTTP 201s and 26 HTTP 503s, with zero 502s. The 974 accepted orders delivered, and the inventory and ledger both retained 26 units with zero held. The hosted benchmark is the clean run shown in the recording. [Hosted verification](https://github.com/arunpragash-ap/cloud-native-backend-engineer/actions/runs/47779756655)
