# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

Event-driven order management: four Spring Boot 4.1 / Java 21 services (order, inventory, payment, notification) coordinated by a saga orchestrator (in the Order Service) over Kafka, one PostgreSQL database each. The README explains the patterns and design decisions in depth; the user is learning event-driven architecture, so keep Javadoc and "why" comments thorough.

## Commands

```bash
cp .env.example .env                                   # optional: override ports/endpoints (defaults work without it)
docker compose up -d postgres kafka kafka-ui jaeger   # infra only (to run services from the IDE)
docker compose up -d --build                           # infra + all four services
# No parent/aggregator pom: every module is a standalone Maven project (parent = spring-boot-starter-parent).
# Install the shared libraries first, and again after changing them:
for m in events-contract messaging-support testing-support; do mvn -f $m install -DskipTests; done
mvn -f order-service -DskipTests package                                 # build one service (likewise the other three)
mvn -f order-service test -Dtest='!*IntegrationTest' -Dsurefire.failIfNoSpecifiedTests=false   # unit tests only, no Docker
mvn -f order-service test                                                # unit + integration tests (Testcontainers; Docker must be running)
mvn -f inventory-service test -Dtest=ReservationServiceTest              # single unit test class
mvn -f order-service test -Dtest=OrderSagaIntegrationTest               # single integration test
mvn -f messaging-support test                                            # shared-library unit tests (EventSerdeTest)
scripts/demo.sh                                        # end-to-end scenarios against running services (needs curl, jq)
```

Integration tests are plain JUnit tests named `*IntegrationTest`; they run in the normal test phase, so `mvn test` also needs Docker. Shared versions (Boot 4.1.2, Java 21, `1.0.0-orchestrator-SNAPSHOT` for the internal libraries, springdoc) are repeated in each module's pom; bump them everywhere together.

## Architecture (big picture)

Visual walkthrough (services, topics, happy path, compensation, outbox): `docs/order-flow.html`.

- `events-contract`: the wire contract. `EventType` is the registry mapping each event to its topic and payload class; `EventEnvelope.wrap(payload)` builds the envelope. Adding an event = payload record + one `EventType` line.
- `messaging-support`: auto-configured plumbing used by every service (see `MessagingAutoConfiguration`): `OutboxService` (write event in the business transaction), `OutboxPublisher` (scheduled poll with `FOR UPDATE SKIP LOCKED`, forwards a stored `traceparent` header), `IdempotentEventProcessor` (`processed_events` insert + handler in one transaction), `EventDispatcher` (parse, MDC, idempotency), `KafkaErrorHandlingConfig` (backoff + `.DLT`). Shared defaults come from `messaging-defaults.yml`, imported by each service via `spring.config.import`. Shared tables come from Flyway migration `db/messaging/V0_1__...sql` (service migrations are V1+).
- `testing-support` (test scope): `ContainersConfig` (Testcontainers Postgres + Kafka via `@ServiceConnection`) and `KafkaTestClient` (`send` raw JSON to a topic, `readUntil` a predicate matches or a timeout) used by every `*IntegrationTest`.
- Each service: a `@KafkaListener` (manual ack, calls `dispatcher.dispatch(...)` then `ack.acknowledge()`), a handler with a pattern-matching `switch` on the payload type, domain logic, REST controllers.
- Saga (orchestration): the `OrderSagaOrchestrator` in the Order Service owns the flow and persists its state in `order_saga` (`SagaState`). It sends commands (`ReserveStock` → Inventory, `ChargePayment` → Payment, then `CommitStock`) on `inventory-commands`/`payment-commands`, and reacts to the replies on `inventory-events`/`payment-events` (`InventoryReserved`/`...Failed`, `PaymentSucceeded`/`PaymentFailed`). Compensation is explicit: `ReleaseStock`, `RefundPayment`. Participants never listen to each other. The orchestrator must tolerate duplicate, late and cross-topic out-of-order replies (check the saga state first). `ReleaseStock` always replies `InventoryReleased` because the saga waits for it.
- Business failures (decline, out of stock) are events; technical failures (gateway outage) are exceptions that go through retry then DLT.

## Keeping it an orchestration

This repo is a saga **orchestration** on purpose: one coordinator, participants that obey. Do not drift into a choreography by accident.

- The flow lives in `OrderSagaOrchestrator`. New steps, branches and compensations go there, never in a participant.
- Inventory and Payment listen only to their own `*-commands` topic. Commands are imperatives with one consumer; replies are past-tense facts on `*-events`.
- No service calls another service's API in the order flow.
- Label every change that adds or alters a command, reply, listener or the orchestrator with `Coordination: orchestration` or `Coordination: choreography (reason)` in the commit message. If the flow changes, update `docs/order-flow.html` and keep its "Orchestration" labels accurate.
- This project is the twin of the choreography project at `/Users/bishnu/projects/order-mgmt-system-choreography`. The shared libraries use the version `1.0.0-orchestrator-SNAPSHOT` so installing them never overwrites the other project's artifacts in `~/.m2`.

## Gotchas

- Spring Boot 4 / Jackson 3: JSON classes are `tools.jackson.*` (`JsonMapper`, `asString()`), test annotations live in new packages (e.g. `org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc`).
- Hibernate runs with `ddl-auto: validate`: entity column types must match the Flyway SQL exactly (e.g. use `VARCHAR(3)`, not `CHAR(3)`). Editing an applied migration breaks Flyway checksums on existing databases; reset with `docker compose down -v`.
- The shell used here may have `noclobber` set: use `>|` to overwrite files from scripts. `rm` is aliased to `trash` (rejects `-rf`); use `/bin/rm`.
- Consumer group id = service name (`order-service`, etc.); topics `inventory-commands`, `payment-commands`, `order-events`, `inventory-events`, `payment-events` (3 partitions, keyed by orderId) plus `<topic>.DLT` (1 partition) are created at startup by `NewTopic` beans in `MessagingAutoConfiguration`, not by Compose. Ports: services 8081-8084, Kafka 9092 (host) / 29092 (containers), Postgres 5432, Kafka UI 8090, Jaeger 16686.
- Each service's DB user/password equals its database name (`orders`, `inventory`, `payments`, `notifications`), created by `infra/init-databases.sh` only when the Postgres volume is first created.
- Ports and service endpoints are compose variables with defaults; copy `.env.example` to `.env` (gitignored) to override. DB credentials stay hardcoded (local dev only).
- Jaeger only ingests traces. Compose points trace export at `http://jaeger:4318/v1/traces` and disables OTLP metrics export (`MANAGEMENT_OTLP_METRICS_EXPORT_ENABLED=false`); otherwise the meter registry logs `Failed to publish metrics to OTLP receiver` (ConnectException to `localhost:4318`) on every interval.
- Mock payment gateway behaviour is chosen by the order's `paymentMethod` token (`tok_success`, `tok_declined`, `tok_insufficient_funds`, `tok_gateway_error`).
- Both this project and the choreography twin default to the same host ports (8081-8084, 5432, 9092, 8090, 16686). To run both stacks at once, override the ports in this project's `.env`; Kafka's host port 9092 is not configurable, so stop one stack before starting the other. Compose project names differ (`order-mgmt-orchestrator`), so containers and volumes do not collide.
