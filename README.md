# Order Management System Orchestrator

A small but realistic e-commerce backend built to **learn and demonstrate saga orchestration over Kafka**:
four Spring Boot microservices that never call each other directly. The Order Service hosts a **saga
orchestrator** that sends commands to the Inventory and Payment services and reacts to their replies; the
services talk only through Apache Kafka.

> This is the **orchestration** twin of the choreography project (same domain, same stack, same tests). There the
> services react to each other's events and nobody is in charge; here one service owns the flow.

* **Java 21**, **Spring Boot 4.1**, Spring Kafka, Spring Data JPA, Flyway
* **Apache Kafka 4.3** (KRaft, no ZooKeeper), **PostgreSQL 18**
* OpenTelemetry tracing (Jaeger), structured logging, springdoc OpenAPI
* Testcontainers integration tests, plus an end-to-end demo script

> Java 21 is used instead of 17 because it is the current LTS and the Boot 4 baseline recommendation;
> the code uses pattern matching for `switch` (Java 21).

> **Coordination style: orchestration.** One service, the orchestrator inside the Order Service, owns the order
> flow. It sends **commands** (imperatives: `ReserveStock`, `ChargePayment`) to the other services, waits for their
> **replies** (past-tense facts: `InventoryReserved`, `PaymentFailed`), keeps the saga state in its own table and
> decides the next step, including the undo. The participants only obey and answer; they never listen to each
> other. The alternative, *choreography*, has no coordinator: each service reacts to the others' events. Details in
> [section 2](#the-saga-orchestration), rules for changing it in [section 8](#8-keeping-it-an-orchestration).

---

## 1. Run it in 3 minutes

Prerequisites: Docker (with Compose v2), `curl` and `jq` for the demo script.

```bash
cp .env.example .env                  # optional: only needed to override ports or endpoints (all have defaults)
docker compose up -d --build          # infra + all four services (first build takes a few minutes)
scripts/demo.sh                       # runs every scenario and checks the results
```

| What | URL |
|---|---|
| Order API (Swagger UI) | http://localhost:8081/swagger-ui.html |
| Inventory API | http://localhost:8082/swagger-ui.html |
| Payment API | http://localhost:8083/swagger-ui.html |
| Notification API | http://localhost:8084/swagger-ui.html |
| Kafka UI (topics, messages, DLT) | http://localhost:8090 |
| Jaeger (distributed traces) | http://localhost:16686 |

Place an order by hand:

```bash
curl -s -X POST localhost:8081/api/orders -H 'Content-Type: application/json' -d '{
  "customerId": "cust-1", "customerEmail": "alice@example.com", "currency": "USD",
  "paymentMethod": "tok_success",
  "items": [{"productId": "SKU-HEADPHONES", "quantity": 2, "unitPrice": 49.90}]}' | jq

curl -s localhost:8081/api/orders/<id> | jq     # watch the status history: PENDING -> INVENTORY_RESERVED -> CONFIRMED
```

Run only the infrastructure and start services from your IDE or Maven:

```bash
docker compose up -d postgres kafka kafka-ui jaeger
for m in events-contract messaging-support testing-support; do mvn -f $m install -DskipTests; done   # shared libraries
mvn -f order-service -DskipTests package                                                            # likewise the other three
java -jar order-service/target/order-service-1.0.0-orchestrator-SNAPSHOT.jar      # likewise for the other three
```

Stop everything: `docker compose down` (add `-v` to also wipe the databases).

### Test scenarios (the `paymentMethod` token drives the mock gateway)

| Token | What happens |
|---|---|
| `tok_success` (default) | Order is confirmed, customer notified |
| `tok_declined` / `tok_insufficient_funds` | Payment fails, order cancelled, **stock released** (compensation) |
| `tok_gateway_error` | Gateway outage: the consumer retries with backoff, then the `ChargePayment` command goes to the **dead-letter topic** |
| `productId: SKU-LIMITED, quantity: 5` | Out of stock (only 1 unit): order cancelled, nothing charged |
| `POST /api/orders/{id}/cancel` | Customer cancellation while stock or payment is pending: the orchestrator releases the stock and refunds a charge that may be in flight. Not possible once the order is confirmed |
| same `Idempotency-Key` header twice | Second call returns the first order, nothing new is created |

Seed products: `SKU-LAPTOP` (10), `SKU-PHONE` (25), `SKU-HEADPHONES` (100), `SKU-KEYBOARD` (50), `SKU-LIMITED` (1).

---

## 2. Architecture

> Prefer pictures? Open [`docs/order-flow.html`](docs/order-flow.html) in a browser for diagrams of the architecture, the happy path, failure compensation and the outbox plumbing.

```
                     commands                          replies / announcements
              ┌──► inventory-commands ──► INVENTORY ──► inventory-events ──┐
              │      ReserveStock           (obeys)       InventoryReserved │
              │      CommitStock                          ...ReservationFailed
  client      │      ReleaseStock                         ...ReservationExpired
 ──REST──► ORDER SERVICE                                  InventoryReleased │
           (orchestrator)  ◄───────────────────────────────────────────────┤
              │                                                             │
              ├──► payment-commands ──► PAYMENT ──► payment-events ─────────┘
              │      ChargePayment       (obeys)      PaymentSucceeded / PaymentFailed / PaymentRefunded
              │      RefundPayment
              │
              └──► order-events ──► NOTIFICATION   (OrderConfirmed / OrderCancelled announcements)

 Each service has its OWN PostgreSQL database:  orders (+ saga state) | inventory | payments | notifications
```

### The saga (orchestration)

A *saga* is a business transaction spread over several services, each with its own database. There is no
distributed transaction (2PC). Instead each service performs a **local** transaction, and if a step fails,
**compensating** actions undo the earlier ones.

This system uses **orchestration**: the `OrderSagaOrchestrator` (Order Service) is the only component that knows
the whole flow. It stores where each order is in the `order_saga` table (`SagaState`) and, for every reply it
receives, decides the next command.

**Choreography vs orchestration in 30 seconds**

| | Orchestration (this repo) | Choreography (not used here) |
|---|---|---|
| Who decides the next step? | One orchestrator service | Each service, by reacting to events |
| What travels between services? | Commands (`ReserveStock`) and replies (`InventoryReserved`) | Events: facts about the past (`OrderCreated`) |
| Where does the flow live? | In one place (a state machine plus the `order_saga` row) | Spread across all services |
| Undo on failure | The orchestrator sends explicit undo commands | Whoever holds something reacts to `OrderCancelled` |

Pictures are in [`docs/order-flow.html`](docs/order-flow.html) (open it locally in a browser).

**Happy path**
```
Order        saves PENDING order + saga AWAITING_STOCK ... sends ReserveStock
Inventory    reserves stock ............................. replies InventoryReserved
Order        saga AWAITING_PAYMENT ...................... sends ChargePayment
Payment      charges the customer ....................... replies PaymentSucceeded
Order        marks CONFIRMED, saga COMPLETED ............ sends CommitStock, announces OrderConfirmed
Inventory    turns the reservation into a sale
Notification sends the confirmation e-mail
```

**Failure path (payment declined)**
```
Payment      gateway declines ........................... replies PaymentFailed
Order        marks CANCELLED, saga COMPENSATING ......... announces OrderCancelled, sends ReleaseStock   <- compensation
Inventory    releases the stock ......................... replies InventoryReleased
Order        saga CANCELLED
Notification sends the cancellation e-mail
```

The orchestrator chooses the compensation from where the saga is: out of stock needs none, a declined card
releases the stock, a customer cancel while payment is pending releases the stock *and* sends `RefundPayment`.

### Saga state

```
AWAITING_STOCK ──InventoryReserved──► AWAITING_PAYMENT ──PaymentSucceeded──► COMPLETED
      │                                      │
      │ InventoryReservationFailed           │ PaymentFailed / customer cancel / reservation expired
      ▼                                      ▼
  CANCELLED  ◄────InventoryReleased────  COMPENSATING
```
The saga state is the orchestrator's bookkeeping; the order status below is what the customer sees.

### Order lifecycle

```
PENDING ──► INVENTORY_RESERVED ──► CONFIRMED
   │                │
   └────────────────┴──────────────► CANCELLED
```
`CONFIRMED` and `CANCELLED` are final. The rules live in `OrderStatus`, and the orchestrator first checks the
saga state so duplicate, late or out-of-order replies are ignored safely.

### Message catalogue

Commands and events share one **envelope** (`events-contract/.../EventEnvelope.java`):

```json
{
  "eventId": "6f1c…",             // unique, used for idempotency
  "eventType": "PaymentSucceeded",
  "schemaVersion": 1,             // lets payloads evolve
  "occurredAt": "2026-11-08T14:00:00Z",
  "aggregateId": "b2d9…",         // the order id, also the Kafka message key
  "payload": { "orderId": "b2d9…", "paymentId": "…", "amount": 99.80, "currency": "USD" }
}
```

| Topic (key = orderId) | Producer | Messages | Consumer |
|---|---|---|---|
| `inventory-commands` | Order (orchestrator) | commands `ReserveStock`, `CommitStock`, `ReleaseStock` | Inventory |
| `payment-commands` | Order (orchestrator) | commands `ChargePayment`, `RefundPayment` | Payment |
| `inventory-events` | Inventory | replies `InventoryReserved`, `InventoryReservationFailed`, `InventoryReleased`; unsolicited `InventoryReservationExpired` | Order |
| `payment-events` | Payment | replies `PaymentSucceeded`, `PaymentFailed`, `PaymentRefunded` | Order |
| `order-events` | Order | announcements `OrderConfirmed`, `OrderCancelled` | Notification |

Every command has exactly one consumer. Because commands for one order share a key, a participant always sees them in
the order they were sent (so `ReleaseStock` is processed after the `ReserveStock` it undoes).

Each topic has 3 partitions and a dead-letter topic `<topic>.DLT`.

---

## 3. The patterns, explained

If this is your first event-driven system, read these in order. Each points to the class that implements it.

### Transactional Outbox, `messaging-support/.../OutboxService.java`, `OutboxPublisher.java`
**Problem:** a service must update its database *and* publish an event. Two systems, no shared transaction. If it
saves and then crashes before publishing, the saga silently stalls. If it publishes first and the save fails, the world
sees something that never happened.
**Solution:** write the event to an `outbox_events` table **in the same DB transaction** as the business change. A
background poller (`OutboxPublisher`, every 500 ms) reads unpublished rows, sends them to Kafka, and marks them
published. The state change and the event are atomic.
**Details worth knowing:** the poll query uses `FOR UPDATE SKIP LOCKED` so several instances can poll safely; rows are
sent in id order and the batch stops at the first failure to preserve ordering; delivery is **at least once**.

### Idempotent consumer, `IdempotentEventProcessor.java`
At-least-once delivery means duplicates *will* happen (consumer restart, rebalance, publisher crash). Each service
inserts the event id into `processed_events` **in the same transaction** as its business change, using
`INSERT … ON CONFLICT DO NOTHING`. Nothing inserted means duplicate, so skip. Because both writes commit together, a crash
can never leave "marked processed but not applied".
More layers exist where money is involved: unique `order_id` on `payments`, unique `order_id` on `reservations`, and an
idempotency key passed to the payment gateway.

### Manual acknowledgement and offsets, `*EventListener.java`
Kafka remembers per consumer group how far each partition has been read (the *offset*). With `ack-mode: manual` the
listener calls `ack.acknowledge()` only **after** the database transaction committed. Crash before that and the
message is re-delivered (and deduplicated, see above). Auto-commit is off.

### Retry and dead-letter topics, `KafkaErrorHandlingConfig.java`
If a handler throws, the transaction rolls back and nothing is acknowledged. The error handler re-delivers with
exponential backoff (1 s, 2 s, 4 s, 8 s). After the last retry the record is copied to `<topic>.DLT` with the exception in
headers, and the offset is committed so one bad message cannot block the partition. Unparseable messages skip the
retries (retrying cannot help). Try it with `tok_gateway_error` and look at `payment-commands.DLT` in Kafka UI.

> Business failures (declined card, out of stock) are **not** exceptions. They are normal outcomes that produce
> `PaymentFailed` / `InventoryReservationFailed` events. Exceptions are for technical problems (gateway down, database
> unreachable), which are worth retrying.

### Compensating transactions
Compensation is an explicit command from the orchestrator: `ReleaseStock` undoes `ReserveStock`, `RefundPayment` undoes
`ChargePayment`. Both are idempotent. `ReleaseStock` **always** replies `InventoryReleased`, even when there was nothing
to release, because the orchestrator waits for that reply to finish the saga (`COMPENSATING` to `CANCELLED`). A
`RefundPayment` that arrives before any charge stores a `CANCELLED` placeholder so a charge that is still in flight is skipped.

### Ordering
Kafka orders records only within a partition. Every message is keyed by `orderId`, so the commands sent to one participant
for one order stay in order. Replies come from different topics with no ordering guarantee between them, which is why the
orchestrator checks the saga state before acting on a reply (see `OrderSagaOrchestrator`).

### Reservation timeout
Inventory releases reservations that got no payment result within `inventory.reservation-ttl` (default 2 min) and
publishes `InventoryReservationExpired`. The orchestrator cancels the order and sends `RefundPayment`, which also blocks a
charge that might still arrive. Abandoned orders never hold stock forever. Set `INVENTORY_RESERVATION_TTL=20s` to watch it.

### Observability
* **Tracing:** the REST request starts a trace; the trace context is saved in the outbox row and sent as the
  `traceparent` Kafka header; consumers continue the same trace. One order is one `traceId` across all four services
  (spans are exported via OTLP to Jaeger).
* **Logging:** every line shows `[traceId] [order=<orderId>]`. Set `SPRING_PROFILES_ACTIVE=json-logs` for JSON logs.
  Follow one order with `docker compose logs | grep <orderId>`.

---

## 4. Project structure

```
events-contract/      Topics, EventEnvelope, EventType registry, command and event records. No dependencies.
messaging-support/    Reusable plumbing used by every service (outbox, publisher, idempotency, error handling, shared config)
order-service/        REST API, order aggregate, SAGA ORCHESTRATOR         :8081  db: orders (+ order_saga)
inventory-service/    Participant: stock, reservations, expiry job         :8082  db: inventory
payment-service/      Participant: mock gateway, payments, refunds         :8083  db: payments
notification-service/ Consumer only: stores and "sends" notifications      :8084  db: notifications
testing-support/      Testcontainers config + tiny Kafka test client (test scope)
infra/                Postgres init script (one database + user per service)
scripts/demo.sh       End-to-end scenarios against the running system
```

Inside a service: domain entities and repositories, a service class with business logic, an `*EventListener` (Kafka in),
a `web` package (REST), and Flyway migrations in `src/main/resources/db/migration`.

**Suggested reading order:** `Topics` → `EventEnvelope` → `OrderService.createOrder` → `OutboxService` →
`OutboxPublisher` → `InventoryEventListener` → `EventDispatcher` → `IdempotentEventProcessor` →
`ReservationService` → `PaymentService` → `OrderSagaOrchestrator` (the heart of this project).

---

## 5. Key design decisions

| Decision | Why | Trade-off |
|---|---|---|
| Orchestration, not choreography | The whole flow, its state and its compensation live in one place, easy to read, test and extend with new steps | The Order Service knows every step (and every command), and it is a central coordinator to keep available |
| Database per service (one Postgres server, four databases and logins) | Real isolation: a service cannot read another's tables | One server in dev; production would use separate instances |
| Polling outbox, not CDC (Debezium) | Zero extra infrastructure, easy to understand | Small latency (≤ poll interval) and polling load |
| JSON events, shared `events-contract` module | Simple, readable in Kafka UI | Services share a library version; production would use Avro/Protobuf and a schema registry |
| Plain JDBC for the outbox, JPA for the domain | Outbox SQL (`SKIP LOCKED`) is clearer in SQL; both join the same transaction | Two data-access styles |
| Shared `messaging-support` library | One audited implementation of the hard parts | Teams must upgrade it together |
| Pessimistic locks on stock rows, optimistic `@Version` elsewhere | No overselling under concurrency; cheap conflict detection for orders | Lock contention on very hot products |
| Gateway outage = exception (retry, then DLT), decline = event | Don't cancel a customer's order because the provider had a bad minute | Needs DLT monitoring/replay |
| Client supplies unit prices | Keeps the demo small | A real system prices from a catalogue service |

### Known limitations / next steps for production
* No authentication/authorization.
* `CommitStock` is fire and forget: the saga is `COMPLETED` without a confirmation from Inventory. A lost commit would
  leave stock reserved until the reservation expires.
* The customer can cancel only while the saga waits for stock or payment; once payment succeeded the order is final.
* The orchestrator is not a workflow engine: there is no saga timeout of its own (it relies on Inventory's expiry
  event) and no replay tool for stuck sagas. Temporal or Camunda would add both.
* The mock gateway is called inside the DB transaction; at scale, record a `PENDING` payment first and call the
  gateway outside the transaction.
* DLT records must be inspected manually (Kafka UI); there is no replay tool.
* `processed_events` and published `outbox_events` rows are never purged; add a retention job.
* The outbox publisher stops a batch at the first failure (preserves order, but a poison row blocks later rows).
* Single Kafka broker with replication factor 1.
* A payment succeeding at the same instant a reservation expires is possible; the refund path covers it
  (the order is cancelled, so Payment refunds).

---

## 6. Tests

```bash
# Each module is an independent Maven project (no parent pom): install the shared libraries first, then test per service.
for m in events-contract messaging-support testing-support; do mvn -f $m install -DskipTests; done
mvn -f order-service test -Dtest='!*IntegrationTest' -Dsurefire.failIfNoSpecifiedTests=false   # unit tests only (fast, no Docker)
mvn -f order-service test   # unit + integration tests (Testcontainers starts Postgres and Kafka, needs Docker)
scripts/demo.sh     # end-to-end against the running system
```

* **Unit tests:** order state machine, orchestrator decisions per saga state (including out-of-order, late and duplicate replies), inventory
  all-or-nothing reservation, release/commit, payment charge/decline/refund/idempotency, mock gateway, event serialization.
* **Integration tests (real Kafka + PostgreSQL):** each participant receives commands and produces the expected replies and
  database state, including duplicate delivery, replayed commands, and a refund racing a charge. The Order
  Service test plays the participants by publishing replies, and checks the commands the orchestrator sends back.
* **End-to-end:** `scripts/demo.sh` runs happy path, declined payment with compensation, out of stock, customer
  cancellation, idempotency key and the gateway-outage dead-letter path across all four running services.

Run one test: `mvn -f inventory-service test -Dtest=ReservationServiceTest`.

## 7. Configuration

Every service reads environment variables with sensible local defaults (`application.yml`); shared Kafka, outbox and logging
defaults live in `messaging-support/src/main/resources/messaging-defaults.yml`.

| Variable | Default | Meaning |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka address (`kafka:29092` inside Compose) |
| `DB_HOST`, `DB_PORT`, `DB_USER`, `DB_PASSWORD` | `localhost`, `5432`, service name, service name | Database connection |
| `OUTBOX_POLL_INTERVAL_MS` | `500` | Outbox polling interval |
| `INVENTORY_RESERVATION_TTL` | `2m` | Unpaid reservations expire after this |
| `OTEL_EXPORTER_OTLP_TRACES_ENDPOINT` | `http://localhost:4318/v1/traces` | Trace exporter (Jaeger) |
| `SPRING_PROFILES_ACTIVE` | | `json-logs` for JSON logging |

### Overriding Compose settings with `.env`

Compose reads a `.env` file next to `docker-compose.yml`. Copy the template to change host ports (for example when 5432 is
already taken) or service endpoints; every variable has a default, so the file is optional:

```bash
cp .env.example .env     # .env is gitignored; edit the values you want to change
docker compose up -d --build
```

`.env` only affects Compose. Services started from the IDE read your shell or run-configuration environment instead.

Database credentials in this repo are demo values for local use only.

## 8. Keeping it an orchestration

This system is deliberately an orchestration, so anyone changing the flow keeps it that way or says clearly that
they are not.

Rules:

1. The **flow lives in `OrderSagaOrchestrator`**. A new step, branch or compensation is added there, never in a participant.
2. Participants (Inventory, Payment) listen **only to their own `*-commands` topic**. They never consume another
   service's events and never decide the next step.
3. **Commands are imperatives, replies are past-tense facts.** Every command has exactly one consumer and gets a reply
   (except `CommitStock`, see the shortcuts).
4. The orchestrator persists its state (`order_saga`) in the same transaction as the order and the next command.
5. Every reply handler checks the saga state first and ignores replies that no longer apply.
6. No service calls another service's API in the order flow.

**Label every flow change.** Any change that adds or alters a command, a reply, a listener or the orchestrator states, in its
commit or pull request description, one of:

* `Coordination: orchestration` (the change follows the rules above), or
* `Coordination: choreography (reason)` (the change deliberately departs from them, with the reason).

A change that alters the flow also updates `docs/order-flow.html` and keeps its "Orchestration" labels accurate.
