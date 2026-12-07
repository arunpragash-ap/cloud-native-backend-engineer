# Multi-warehouse fulfillment architecture

Proposed design for review. The Compose deployment uses one application image with independent API, worker, publisher and scheduler entry points. PostgreSQL owns orders, stock, shipment legs and durable work. All providers and sales channels use fake data.

## Components and deployment

```mermaid
flowchart LR
    C["Sales channels, operators and Swagger UI"] --> N["nginx"]
    N --> A["FastAPI × 2"]
    A -->|Rate limits and cache| R[(Redis)]
    A -->|Order, webhook inbox and outbox writes| D[("PostgreSQL · includes failed_jobs table")]
    P["Outbox publishers × 2"] -->|Poll and lease due outbox rows| D
    P -->|Persistent publish with mandatory routing| Q["RabbitMQ work queues"]
    Q --> W["Workers × 2"]
    W -->|State, ledger and event writes| D
    W -->|Transient failure| T["Delayed retry queues"]
    T -->|Original queue name| Q
    W -->|Retry budget exhausted| L["Dead-letter queue"]
    W -->|Prerequisite pending| H["Deferral queue · separate budget"]
    H -->|Original queue name| Q
    W -->|Deferral limit reached| L
    L --> J["DLQ consumer"]
    J -->|Insert failed_jobs row before ack| D
    A -->|Operator replay checks role and tenant on failed_jobs row| D
    A -->|Atomic replay audit and outbox insert| D
    W -->|Idempotent requests| F["Fake payment and shipping providers"]
    F -->|Signed callbacks| N
    S["Schedulers × 2"] -->|Claim due rows and enqueue commands| D
    M["One-off migration job"] -->|Migration role| D
    G["Prometheus scraper"] -->|Scrape each replica| W
    G -->|Scrape each replica| A
    G -->|Outbox pending count and oldest pending age| P
    G -->|Scheduler claim lag| S
    G -->|Queue metrics| Q
    W -->|Spans| O["OTel collector"]
    A -->|Spans| O
```

| Responsibility | Local | AWS deployment target |
|---|---|---|
| Ingress and application | nginx and Compose services | Application Load Balancer and independent ECS Fargate API, worker and publisher services across two Availability Zones |
| Durable state, cache and broker | PostgreSQL, Redis and RabbitMQ containers | Private RDS PostgreSQL, ElastiCache and Amazon MQ for RabbitMQ |
| Scheduled work | Periodic scheduler container | Dedicated scheduler service with database leases |
| Secrets and telemetry | Runtime environment, per-container metrics and OpenTelemetry | Secrets Manager, ECS task roles and CloudWatch |

Run multiple API and worker tasks and scale them independently. Scale API tasks by request load, and scale worker tasks by queue depth and message age. Bound total database connections when choosing replica counts. Timed Mumbai verification used a single low-cost EC2 host and private managed data services.

## Domain event flows

Declare shared RabbitMQ queues durable. The local single-node broker uses classic work queues and quorum delay queues for at-least-once dead lettering. Use exclusive queues for temporary consumers. Publishers send persistent messages to the `fulfillment.events` topic exchange. Each arrow from the exchange identifies the event and its routing key. Consumers check business prerequisites using durable order and leg state. Each order event, including a leg event, increments `orders.version` under the order row lock in the outbox transaction.

```mermaid
flowchart LR
    P["Outbox publishers"] --> X{"fulfillment.events"}
    X -->|OrderCreated · order.created| R["reservation queue"] --> RW["Reservation worker"]
    X -->|InventoryReserved · inventory.reserved| B["payment queue"] --> BW["Payment worker"]
    X -->|PaymentConfirmed · payment.confirmed| F["fulfillment queue"] --> FW["Fulfillment worker"]
    X -->|ShipmentCreated · shipment.created| N["notification queue"] --> NW["Notification worker"]
    X -->|OrderCancelled · order.cancelled| C["compensation queue"] --> CW["Compensation worker"]
```

Expiry, polling, refund and label-void commands and shipment-leg events use the same transactional outbox. The diagram shows the five principal event subscriptions.

Retry, deferral and replay deliveries target one consumer queue through the RabbitMQ default exchange using the original queue name as the routing key. A separate deferral counter and maximum age bound prerequisite checks. Reaching either limit records `prerequisite_missing` in the dead-letter message. The DLQ consumer persists the failure before acknowledging. An authorized operator replays it through the API, which records the audit and enqueues an outbox command for the failed consumer in one transaction.

Worker failures have three delayed retries after the initial attempt. The DLQ consumer delays persistence retries during database outages and keeps the envelope until the database commits it. An operator replay keeps the original message ID and grants a fresh retry budget. If a replay also exhausts its budget, it creates a new failed-job record and retains the first attempt's audit history.

Publisher transport failures release the lease and pause publication until RabbitMQ and the channel are available. Four message-specific failures park the row and emit an error with its event ID. A super admin can request audited republication after repair. A parked event gates subsequent versions of its order. Other orders and commands can continue.

Scheduler replicas claim order and periodic job rows with `FOR UPDATE SKIP LOCKED`. The occurrence command and the source marker or next due time commit together. Workers recheck allocation attempts and current provider state, and maintenance workers deduplicate by message ID. The reconciliation sweep queues missing refund work, repairs eligible offline allocations and records stock discrepancies from one database snapshot. Published outbox rows expire after seven days. Consumer and webhook receipts remain available for replay and audit ordering.

## Reservation and redelivery

```mermaid
sequenceDiagram
    participant A as API
    participant D as PostgreSQL
    participant P as Publisher
    participant Q as RabbitMQ
    participant W as Worker A
    participant B as Worker B
    A->>D: Commit pending order and OrderCreated outbox row
    P->>D: Claim outbox row with expiring lease
    P->>Q: Publish OrderCreated
    Q-->>P: Publisher confirm
    P->>D: Mark routed and confirmed event published
    Q->>W: Deliver reservation job
    W->>D: Begin transaction, deduplicate, lock stock and reserve
    alt Worker dies before order transition
        D->>D: Roll back transaction and release locks
        Q->>B: Redeliver unacknowledged job
        B->>D: Commit receipt, reservation, ledger, state and InventoryReserved
    else Transaction succeeds
        W->>D: Commit receipt, reservation, ledger, state and InventoryReserved
        Note over W: Worker A killed before acknowledgement
        Q->>B: Redeliver unacknowledged job
        B->>D: Find committed consumer receipt and skip effects
    end
    B-->>Q: Acknowledge delivery
```

A publisher crash between broker confirmation and marking the row published also causes redelivery. Consumers deduplicate by consumer and event ID. Order versions govern transition prerequisites. A consumer defers an early event until its prerequisite commits. Split allocation locks inventory rows in stable order and commits every leg in one transaction.

## State and compensation

| From | Command or event | To |
|---|---|---|
| pending | Allocation succeeds or exhausts eligible stock | inventory_reserved or failed |
| inventory_reserved | Verified capture before reservation deadline | payment_confirmed |
| inventory_reserved | Permanent payment failure releases all holds | failed |
| pending or inventory_reserved | Authorized cancellation releases any active holds | cancelled |
| inventory_reserved | Unpaid hold expires and is released | cancelled |
| payment_confirmed | Fulfillment worker accepts work | processing |
| processing | First leg dispatched | shipped |
| shipped | All legs delivered | delivered |
| shipped | All legs terminal, with delivered and cancelled or failed legs | partially_fulfilled |
| shipped | All legs terminal and zero legs delivered | failed |
| payment_confirmed or processing | Permanent failure before dispatch | failed |
| payment_confirmed or processing | Authorized cancellation before dispatch | cancelled |

Reserve first so unpaid holds can expire. Payment and expiry lock the same order. Re-allocation after capture atomically replaces the old holds with committed holds whose expiry is NULL. Expiry rechecks the unpaid order, active hold and elapsed deadline under lock before cancelling. A late capture after expiry leaves the order cancelled and starts an idempotent refund. Before dispatch, a permanent shipment failure voids labels, releases holds and refunds captured funds. After dispatch, cancel remaining unshipped legs and refund their recorded value. If every leg fails with zero deliveries, close as failed. Refund progress has its own status. Stable provider operation keys make retries safe after an ambiguous response.

In the replica demo, nginx resolves all API replicas using Docker DNS, overwrites client forwarding headers and keeps metrics on the internal network. Uvicorn trusts forwarding only from the gateway's dedicated address. Scale stateless API replicas by request rate and latency. Scale workers by queue depth and oldest-job age, with total pools bounded by the PostgreSQL connection budget. Publishers and scheduled jobs claim work in PostgreSQL with SKIP LOCKED. Swagger UI serves as the review interface.
