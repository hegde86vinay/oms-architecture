# Order Management System — Architecture

> **Migration**: IBM Sterling OMS + Oracle DB → Event-Driven Microservices
> **Scale**: 5 million orders/day across physical stores and eCommerce
> **Pattern**: Domain-Driven Design · Event Sourcing · CQRS · Strangler Fig

---

## Table of Contents

1. [System Context & Scale Envelope](#1-system-context--scale-envelope)
2. [Current State — IBM Sterling Monolith](#2-current-state--ibm-sterling-monolith)
3. [Domain Decomposition](#3-domain-decomposition)
4. [Target Architecture — Final State](#4-target-architecture--final-state)
5. [Interim Architecture — Migration Steady State](#5-interim-architecture--migration-steady-state)
6. [Database Strategy (Polyglot Persistence)](#6-database-strategy-polyglot-persistence)
7. [Event Catalog](#7-event-catalog)
8. [Saga Patterns for Distributed Transactions](#8-saga-patterns-for-distributed-transactions)
9. [Strangler Fig Migration Plan](#9-strangler-fig-migration-plan)
10. [Architecture Pros and Cons](#10-architecture-pros-and-cons)
11. [Observability & Operational Concerns](#11-observability--operational-concerns)
12. [Decision Log](#12-decision-log)

---

## 1. System Context & Scale Envelope

### Channels
| Channel | Traffic Share | Order Characteristics |
|---------|-------------|----------------------|
| eCommerce (web / mobile) | ~60% | High volume, payment-first, ATP-sensitive |
| Physical stores (POS/MPOS) | ~35% | In-store pickup, split tender, loyalty |
| B2B / EDI / Marketplace | ~5% | Bulk orders, invoice-based, long SLAs |

### Throughput Targets
| Metric | Value |
|--------|-------|
| Orders/day | 5,000,000 |
| Average orders/sec | ~58 |
| Peak orders/sec (3–5× burst, holiday) | 200–300 |
| Events per order lifecycle | 25–35 |
| Total domain events/day | ~125M–175M |
| Read:Write ratio (order queries) | ~20:1 |
| Data growth (orders + line items, 1 yr) | ~1.8B records |

### Kafka Cluster Sizing
- 5 brokers, replication factor 3
- 60–80 partitions per high-throughput topic
- Partition key: `orderId` — preserves causal ordering within an order
- Retention: 7 days (enables event replay and audit)

---

## 2. Current State — IBM Sterling Monolith

### What Sterling Owns Today

```
┌─────────────────────────────────────────────────────────────────────┐
│                      IBM STERLING OMS                                │
│                                                                      │
│  ┌──────────────┐  ┌──────────────┐  ┌─────────────────────────┐   │
│  │ Order Capture │  │ ATP / Global │  │  Distributed Order Mgmt  │   │
│  │  (all channels│  │  Inventory   │  │  (DOM) — Fulfillment     │   │
│  │  web, POS, B2B│  │  Visibility  │  │  Routing + WMS handoff   │   │
│  └──────────────┘  └──────────────┘  └─────────────────────────┘   │
│                                                                      │
│  ┌──────────────┐  ┌──────────────┐  ┌─────────────────────────┐   │
│  │   Payment     │  │   Returns /  │  │     Notifications        │   │
│  │  Integration  │  │     RMA      │  │  (Email/SMS — limited)   │   │
│  └──────────────┘  └──────────────┘  └─────────────────────────┘   │
│                                                                      │
│  ┌──────────────────────────────────────────────────────────────┐   │
│  │                  Oracle Database (monolithic)                  │   │
│  │  Orders · Inventory · Fulfillment · Payment · Returns ·        │   │
│  │  Catalog · Customer profiles — all in one schema              │   │
│  └──────────────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────┘
```

### Known Pain Points with Sterling + Oracle

| Pain Point | Impact |
|-----------|--------|
| Shared Oracle schema across all domains | Any schema change requires coordinated release across teams; DDL locks on busy tables cause outages |
| Sterling ATP is a bottleneck | Product-page ATP queries contend with order writes on same Oracle tables |
| Packaged application — can't customize core logic | DOM routing rules are black-box; limited extensibility |
| Monolithic deployments | A notification template change requires full Sterling redeploy |
| Scaling model | Vertical only (larger Oracle RAC) — no horizontal scaling per domain |
| Sterling notifications | Templating engine is dated; no real-time push; SMS requires workarounds |
| Audit / event history | State-based DB — reconstructing "what happened to order X" requires join-heavy forensics |

---

## 3. Domain Decomposition

Bounded contexts are derived from Domain-Driven Design. Each domain has:
- A single team ownership
- Its own database (no cross-domain joins)
- An explicit public event contract
- No direct calls to other domains' databases

```
┌────────────────────────────────────────────────────────────────┐
│                     OMS BOUNDED CONTEXTS                        │
│                                                                  │
│  ┌─────────────┐  ┌────────────────┐  ┌──────────────────────┐ │
│  │    ORDER     │  │   INVENTORY    │  │    FULFILLMENT/DOM   │ │
│  │              │  │                │  │                      │ │
│  │ Lifecycle SM │  │ ATP · Reserve  │  │ Routing · WMS · Ship │ │
│  │ CQRS Write   │  │ Allocation     │  │ Wave Planning        │ │
│  └─────────────┘  └────────────────┘  └──────────────────────┘ │
│                                                                  │
│  ┌─────────────┐  ┌────────────────┐  ┌──────────────────────┐ │
│  │   PAYMENT    │  │    CATALOG     │  │     NOTIFICATION     │ │
│  │              │  │                │  │                      │ │
│  │ Auth·Capture │  │ Products·Price │  │ Email·SMS·Push       │ │
│  │ Refunds·PCI  │  │ Promotions     │  │ Templates·Prefs      │ │
│  └─────────────┘  └────────────────┘  └──────────────────────┘ │
│                                                                  │
│  ┌─────────────┐  ┌────────────────┐                           │
│  │   RETURNS    │  │   CUSTOMER     │                           │
│  │              │  │                │                           │
│  │ RMA·Inspect  │  │ Profile·Loyalty│                           │
│  │ Disposition  │  │ Address Book   │                           │
│  └─────────────┘  └────────────────┘                           │
└────────────────────────────────────────────────────────────────┘
```

### Domain Responsibility Matrix

| Domain | Owns | Does NOT own |
|--------|------|-------------|
| **Order** | Order lifecycle (Created→Closed), line items, order state machine, CQRS write side | Payment processing, inventory levels, shipping |
| **Inventory** | ATP numbers, reservations, allocation, stock adjustments | Fulfillment execution, product definitions, pricing |
| **Fulfillment/DOM** | Node routing decisions (DC/store/3PL), pick/pack workflow, carrier integration, shipment tracking | Inventory counts, payment, customer profile |
| **Payment** | Authorization holds, capture, refunds, chargebacks, PCI boundary | Order state, fulfillment routing |
| **Catalog** | Product definitions, attributes, pricing rules, promotions | Stock levels, order state |
| **Customer** | Customer profiles, address book, loyalty points, tier, GDPR deletion | Orders (holds reference only), payment credentials |
| **Notification** | Template management, delivery, opt-out, delivery tracking | All upstream business logic — pure event consumer |
| **Returns** | RMA lifecycle, inspection, disposition, refund trigger | Payment processing (triggers it), inventory restock (triggers it) |

---

## 4. Target Architecture — Final State

> Sterling fully decommissioned. Oracle DB retired. All domains own their data.

```
╔══════════════════════════════════════════════════════════════════════════════╗
║                         CHANNEL INGESTION LAYER                              ║
║                                                                              ║
║  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐  ┌────────────────┐  ║
║  │  eCommerce   │  │  Store POS   │  │  B2B / EDI   │  │  Marketplace   │  ║
║  │  BFF (Web /  │  │  MPOS API    │  │  Partner API │  │  Connector     │  ║
║  │  Mobile API) │  │              │  │              │  │                │  ║
║  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘  └───────┬────────┘  ║
╚═════════╪════════════════╪═════════════════╪══════════════════╪════════════╝
          └────────────────┴─────────────────┴──────────────────┘
                                      │
                     ┌────────────────▼────────────────┐
                     │         API GATEWAY              │
                     │  (Kong / AWS API GW / Apigee)    │
                     │  Rate limiting · Auth (JWT/OAuth) │
                     │  TLS termination · Request routing│
                     └────────────────┬────────────────┘
                                      │
          ┌───────────────────────────┼───────────────────────────┐
          │                           │                           │
          ▼                           ▼                           ▼
┌──────────────────┐       ┌──────────────────┐       ┌──────────────────────┐
│  ORDER SERVICE   │       │INVENTORY SERVICE │       │  FULFILLMENT SERVICE │
│                  │       │                  │       │  (DOM + WMS)         │
│ Write side/CQRS  │       │ ATP (Redis)      │       │                      │
│ PostgreSQL+Outbox│       │ Reservations     │       │ Routing Engine       │
│ Saga coordinator │       │ PostgreSQL (SoT) │       │ Wave Planning        │
│                  │       │ Redis (ATP cache)│       │ PostgreSQL           │
└────────┬─────────┘       └────────┬─────────┘       └──────────┬───────────┘
         │                          │                             │
         ▼                          ▼                             ▼
┌──────────────────┐       ┌──────────────────┐       ┌──────────────────────┐
│  PAYMENT SERVICE │       │  CATALOG SERVICE │       │  NOTIFICATION SVC    │
│  (PCI isolated)  │       │                  │       │                      │
│ Auth·Capture     │       │ Products         │       │ Email (SES/SendGrid) │
│ Refunds          │       │ Pricing Rules    │       │ SMS (Twilio/SNS)     │
│ PostgreSQL       │       │ MongoDB          │       │ Push (FCM/APNs)      │
└────────┬─────────┘       │ Elasticsearch    │       │ PostgreSQL/DynamoDB  │
         │                 └────────┬─────────┘       └──────────┬───────────┘
         ▼                          │                             │
┌──────────────────┐                │                ┌──────────────────────┐
│  RETURNS SERVICE │                │                │   CUSTOMER SERVICE   │
│                  │                │                │                      │
│ RMA lifecycle    │                │                │ Profiles · Loyalty   │
│ Inspection       │                │                │ Address Book         │
│ PostgreSQL       │                │                │ PostgreSQL           │
└────────┬─────────┘                │                └──────────┬───────────┘
         │                          │                             │
         └──────────────────────────┴─────────────────────────────┘
                                      │
                     ┌────────────────▼────────────────────────────┐
                     │           APACHE KAFKA (Event Bus)           │
                     │                                              │
                     │  Topics (partitioned by orderId, RF=3):      │
                     │  · order-events      (60–80 partitions)      │
                     │  · inventory-events  (60–80 partitions)      │
                     │  · fulfillment-events(40–60 partitions)      │
                     │  · payment-events    (40–60 partitions)      │
                     │  · return-events     (20–40 partitions)      │
                     │  · notification-events (20 partitions)       │
                     │  Schema Registry (Avro/Protobuf contracts)   │
                     └────────────────┬────────────────────────────┘
                                      │
          ┌───────────────────────────┼───────────────────────────┐
          ▼                           ▼                           ▼
┌──────────────────┐       ┌──────────────────┐       ┌──────────────────────┐
│ ORDER QUERY SVC  │       │    OPENSEARCH    │       │  ANALYTICS DWH       │
│ (CQRS Read Side) │       │  (Order Search)  │       │  (ClickHouse /       │
│                  │       │                  │       │   Redshift)          │
│ PostgreSQL R/O   │       │ Full-text search │       │  Columnar, reporting │
│ Read replicas    │       │ Status filters   │       │  Kafka → Spark/Flink │
│                  │       │ Date range       │       │  ingestion           │
└──────────────────┘       └──────────────────┘       └──────────────────────┘
                                      │
                     ┌────────────────▼────────────────────────────┐
                     │              OBSERVABILITY                    │
                     │  Distributed Tracing: Jaeger (mandatory)     │
                     │  Metrics: Prometheus + Grafana               │
                     │  Logs: ELK Stack (structured JSON logs)      │
                     │  Kafka Lag: Burrow or Confluent Control Plane│
                     │  Alerts: PagerDuty — consumer lag, error rate│
                     └──────────────────────────────────────────────┘
```

### Order Lifecycle State Machine (Final State)

```
                    ┌──────────────┐
         ┌─────────▶│   CREATED    │
         │          └──────┬───────┘
         │                 │ order.validated
         │          ┌──────▼───────┐
         │          │  VALIDATED   │──── order.validation_failed ────▶ REJECTED
         │          └──────┬───────┘
         │                 │ payment.authorized + inventory.reserved
         │          ┌──────▼───────┐
         │          │  CONFIRMED   │
         │          └──────┬───────┘
         │                 │ fulfillment.routed
         │          ┌──────▼───────┐
  order. │          │  IN_FULFIL   │
  cancel │          │   MENT       │
   (if   │          └──────┬───────┘
  pre-   │                 │ shipment.dispatched
  ship)  │          ┌──────▼───────┐
         │          │  SHIPPED     │
         │          └──────┬───────┘
         │                 │ shipment.delivered
         │          ┌──────▼───────┐
         │          │  DELIVERED   │
         │          └──────┬───────┘
         │                 │ (30-day window passes / no return)
         │          ┌──────▼───────┐
         └────────  │    CLOSED    │
                    └──────────────┘
```

---

## 5. Interim Architecture — Migration Steady State

During migration, IBM Sterling and new microservices coexist. The **Strangler Fig Router** (inside API Gateway) directs traffic. The **Anti-Corruption Layer (ACL)** bridges the two worlds.

```
╔══════════════════════════════════════════════════════════════════════╗
║                    CHANNEL INGESTION (unchanged)                     ║
╚══════════════════════════════════════════════════════════════════════╝
                                  │
               ┌──────────────────▼──────────────────────┐
               │         API GATEWAY + FAÇADE             │
               │                                          │
               │  ┌─────────────────────────────────┐    │
               │  │     STRANGLER FIG ROUTER         │    │
               │  │                                  │    │
               │  │  Feature Flags / Traffic %       │    │
               │  │  Route by: domain, channel, %    │    │
               │  │                                  │    │
               │  │  e.g.:                           │    │
               │  │  Notifications → NEW (100%)      │    │
               │  │  Order Search  → NEW (100%)      │    │
               │  │  ATP Reads     → NEW (50%)       │    │
               │  │  Order Capture → STERLING (100%) │    │
               │  └──────────────┬──────────────────┘    │
               └─────────────────┼─────────────────────--┘
                        ┌────────┴────────┐
                        ▼                 ▼
         ┌──────────────────────┐   ┌──────────────────────────────┐
         │   NEW MICROSERVICES  │   │    IBM STERLING OMS           │
         │   (growing)          │   │    (shrinking)                │
         │                      │   │                               │
         │  ✅ Notification Svc  │   │  ✅ Order Capture (phases 1-6)│
         │  ✅ Order Query Svc   │   │  ✅ Core Order Orchestration  │
         │  ✅ Catalog Service   │   │  ✅ Payment (phases 1-5)      │
         │  🔄 Inventory / ATP  │   │  🔄 ATP (phase 4 cutover)    │
         │  🔄 Payment Service  │   │  🔄 Fulfillment (phase 6)    │
         │  ⏳ Fulfillment / DOM │   │  ⏳ Returns (phase 6-7)      │
         │  ⏳ Order Write       │   │  ⏳ Order Capture (phase 7)  │
         │  ⏳ Returns           │   │                               │
         └──────────┬───────────┘   └──────────────┬───────────────┘
                    │                               │
                    │         ┌─────────────────────┘
                    ▼         ▼
         ┌────────────────────────────────┐
         │  ANTI-CORRUPTION LAYER (ACL)   │
         │                                │
         │  Sterling event → Kafka event  │
         │  New domain model ↔ Sterling   │
         │  data model translation         │
         │  Read Sterling Oracle via API  │
         │  (not direct DB access)        │
         └────────────────┬───────────────┘
                          │
         ┌────────────────▼───────────────┐
         │         APACHE KAFKA            │
         │   (shared bus from Day 1)       │
         │   Sterling publishes via ACL    │
         │   New services publish natively │
         └────────────────────────────────┘

         ┌────────────────────────────────┐   ┌──────────────────────┐
         │  NEW DATABASES (per domain)    │   │  ORACLE DB (legacy)  │
         │  PostgreSQL / Redis / MongoDB  │   │  Shared schema        │
         │  (growing ownership)           │   │  (shrinking)          │
         └────────────────────────────────┘   └──────────────────────┘
```

### ACL — Anti-Corruption Layer Responsibilities

The ACL is a dedicated adapter service that prevents the new domain model from being corrupted by Sterling's data model:

```
  Sterling                   ACL                        Kafka / New Services
  ──────────────────────────────────────────────────────────────────────────
  YFSOrderChangeEvent  ──▶  translate()  ──▶  order.created (new schema)
  YFSInventoryChange   ──▶  translate()  ──▶  inventory.adjusted
  YFSShipmentNotif     ──▶  translate()  ──▶  shipment.dispatched

  New: inventory.reserved  ──▶  ACL calls Sterling Reserve API (until Phase 4)
  New: order.confirmed     ──▶  ACL calls Sterling updateOrder API (until Phase 7)
```

**ACL Design Rules:**
- ACL calls Sterling APIs — never reads Oracle DB directly
- ACL translates domain concepts (Sterling YFS entities → new bounded context language)
- ACL is disposable: deleted after Sterling is decommissioned
- ACL is stateless: no business logic, pure translation

---

## 6. Database Strategy (Polyglot Persistence)

Each domain owns its database. No cross-domain JOINs. Cross-domain data needs go through events or explicit service API calls.

```
┌─────────────────────────────────────────────────────────────────┐
│                  POLYGLOT PERSISTENCE MAP                        │
│                                                                  │
│  ORDER          ── PostgreSQL (write) + Read replica + Redis    │
│  INVENTORY      ── Redis (ATP/reserve) + PostgreSQL (SoT)       │
│  FULFILLMENT    ── PostgreSQL + Redis (rule cache)              │
│  PAYMENT        ── PostgreSQL (PCI-isolated)                    │
│  CATALOG        ── MongoDB + Elasticsearch                      │
│  CUSTOMER       ── PostgreSQL + Redis (session)                 │
│  NOTIFICATION   ── PostgreSQL or DynamoDB                       │
│  RETURNS        ── PostgreSQL                                   │
│  ORDER SEARCH   ── OpenSearch / Elasticsearch                   │
│  ANALYTICS      ── ClickHouse or AWS Redshift                   │
│  EVENT BUS      ── Apache Kafka (5 brokers, RF=3)               │
└─────────────────────────────────────────────────────────────────┘
```

### Detailed Rationale by Domain

#### Order Service — PostgreSQL
- **Why**: Full ACID guarantees — no partial orders, no double-writes
- **Pattern**: Transactional Outbox — order write + event publish in one DB transaction; Kafka Connect reads the outbox table and publishes to Kafka (avoids dual-write problem)
- **Sharding**: Partition by `order_id` using range or hash; ~50M orders/month fits single PG instance for 2–3 years with read replicas; migrate to Citus at 500M+
- **CQRS**: Commands → PostgreSQL write instance; Queries → read replica(s) or materialized views

```sql
-- Outbox table pattern (prevent dual-write)
CREATE TABLE order_outbox (
  id          UUID PRIMARY KEY,
  event_type  TEXT NOT NULL,           -- 'order.created'
  payload     JSONB NOT NULL,
  created_at  TIMESTAMPTZ DEFAULT NOW(),
  published   BOOLEAN DEFAULT FALSE
);
-- Kafka Connect polls WHERE published = FALSE
```

#### Inventory Service — Redis + PostgreSQL
- **Why Redis**: ATP checks happen on every product page load and at cart checkout — must be sub-millisecond
- **Why PostgreSQL**: Redis is ephemeral; PostgreSQL is the source of truth for authoritative stock levels
- **Atomic reservation**: Lua script in Redis — decrement ATP + write reservation in single atomic op; prevents overselling

```
  PDP request ──▶ Redis ATP check (0.5ms p99)
  Order placed ──▶ Redis Lua reserve (atomic, 1ms p99)
  If Redis miss ──▶ PostgreSQL fallback + warm cache
  Nightly job  ──▶ Redis ↔ PostgreSQL reconciliation
```

#### Payment Service — PostgreSQL (PCI-isolated)
- **Why isolated**: PCI-DSS requires network and data segmentation for cardholder data
- **Idempotency**: `payment_id` (UUID generated by Order service) is a UNIQUE constraint — retries are safe
- **No eventual consistency here**: Payment capture must be consistent before fulfillment proceeds

#### Catalog Service — MongoDB + Elasticsearch
- **Why MongoDB**: Product attributes vary by category (electronics have voltage/wattage; apparel has size/color). Flexible document schema eliminates sparse column hell of relational DBs
- **Why Elasticsearch**: Full-text product search, faceted filtering, autocomplete — native capabilities
- **Cache**: Redis for top 10k products (PDPs, category pages) with 5-min TTL

#### Analytics — ClickHouse
- **Why ClickHouse**: Column-oriented; billion-row aggregation queries (hourly order volume, fulfillment SLA, channel conversion) run in seconds vs minutes on PostgreSQL
- **Ingestion**: Kafka → Flink/Spark → ClickHouse

### CAP Theorem Alignment

| Domain | Requirement | Tradeoff |
|--------|------------|---------|
| Order, Payment | Consistency + Availability | Accept partition risk (single region + failover) |
| Inventory ATP | Availability + Partition Tolerance | Accept eventual consistency (seconds lag OK) |
| Catalog, Notification | Availability + Partition Tolerance | Accept eventual consistency (minutes lag OK) |
| Fulfillment | Consistency + Availability | ACID for routing decisions, Redis for rules cache |

---

## 7. Event Catalog

All events follow the convention: `{domain}.{noun}_{past_tense_verb}`
Payload includes: `eventId` (UUID), `correlationId` (traceId), `timestamp`, `schemaVersion`

### 7.1 Order Events

| Event | Published By | Key Consumers | Trigger |
|-------|-------------|---------------|---------|
| `order.created` | Order Service | Inventory, Payment, Notification | Customer submits order |
| `order.validated` | Order Service | Payment, Inventory | Fraud + rules pass |
| `order.validation_failed` | Order Service | Notification | Fraud / credit fail |
| `order.confirmed` | Order Service | Fulfillment, Notification | Payment + inventory both OK |
| `order.modified` | Order Service | Inventory (re-reserve), Fulfillment | Customer changes items |
| `order.cancelled` | Order Service | Inventory (release), Payment (refund), Fulfillment (cancel), Notification | Customer or system cancel |
| `order.closed` | Order Service | Analytics | 30 days post-delivery, no open return |

### 7.2 Inventory Events

| Event | Published By | Key Consumers | Trigger |
|-------|-------------|---------------|---------|
| `inventory.reserved` | Inventory Service | Fulfillment, ATP updater | Order placed, stock locked |
| `inventory.reservation_expired` | Inventory Service (scheduler) | Saga compensator, Notification | 15-min SLA breach |
| `inventory.allocation_failed` | Inventory Service | Order Service (backorder/cancel) | No network stock |
| `inventory.restocked` | Inventory Service (from WMS/PO) | ATP recalculation, Fulfillment | Purchase order received / return restocked |
| `inventory.reservation_released` | Inventory Service | ATP updater | Order cancel compensation |
| `inventory.adjusted` | Inventory Service | ATP recalculation | Manual stock correction |

### 7.3 Fulfillment Events

| Event | Published By | Key Consumers | Trigger |
|-------|-------------|---------------|---------|
| `fulfillment.routed` | Fulfillment Service | WMS, Notification | DOM selects node |
| `fulfillment.pick_started` | WMS | Notification (optional) | Warehouse begins pick |
| `fulfillment.package_ready` | WMS | Carrier integration, Notification | Packed, label printed |
| `shipment.dispatched` | Carrier API / WMS | Order Service, Notification | Carrier picks up parcel |
| `shipment.in_transit` | Carrier API | Notification | Tracking event |
| `shipment.out_for_delivery` | Carrier API | Notification | Last-mile scan |
| `shipment.delivered` | Carrier API | Order Service (close), Notification | Confirmed delivery |
| `shipment.delivery_failed` | Carrier API | Notification, Customer Service | Failed attempt |
| `fulfillment.cancelled` | Fulfillment Service | WMS, Carrier | Pre-dispatch cancellation |

### 7.4 Payment Events

| Event | Published By | Key Consumers | Trigger |
|-------|-------------|---------------|---------|
| `payment.authorized` | Payment Service | Order orchestrator (saga) | PSP approves hold |
| `payment.captured` | Payment Service | Order Service, Fulfillment, Accounting | Amount charged |
| `payment.failed` | Payment Service | Saga compensator, Notification | PSP declines |
| `payment.refunded` | Payment Service | Order Service, Accounting, Notification | Return / cancel refund |
| `payment.chargeback_received` | Payment Service | Order Service, Customer Service | Bank initiates chargeback |

### 7.5 Return Events

| Event | Published By | Key Consumers | Trigger |
|-------|-------------|---------------|---------|
| `return.requested` | Returns Service | Returns auth service | Customer initiates |
| `return.authorized` | Returns Service | Notification (label), WMS | RMA approved |
| `return.received` | WMS | Inspection process | Package arrives |
| `return.inspected` | WMS | Resolution orchestrator | Condition assessed |
| `refund.processed` | Returns Service | Payment, Notification, Inventory | Resolution complete |

### 7.6 Compensation / Saga Rollback Events

| Event | Trigger | Published By |
|-------|---------|-------------|
| `inventory.reservation_released` | Payment failed / order cancelled | Inventory Service |
| `payment.authorization_voided` | Order cancelled before capture | Payment Service |
| `fulfillment.cancelled` | Order cancelled post-routing | Fulfillment Service |
| `order.compensation_completed` | All saga steps rolled back | Order Service |

---

## 8. Saga Patterns for Distributed Transactions

### 8.1 Order Placement — Choreography Saga

No central coordinator. Each service reacts to events and publishes success/failure.

```
Order Service                Inventory Service           Payment Service
──────────────               ─────────────────           ───────────────
order.created ──────────────▶ reserve stock
                              inventory.reserved ────────▶ authorize payment
                                                           payment.authorized
                                                           │
                              ◀─────────────────────────── payment.authorized
                              (confirm allocation)
                              inventory.allocated
                              │
Order Service ◀───────────── inventory.allocated
order.confirmed ─────────────▶ Fulfillment Service
                               fulfillment.routed

══════ FAILURE PATHS ══════

              inventory.allocation_failed
              │
Order Service ◀─ order.cancelled (reason: no_stock)
              └─▶ Notification: "Item out of stock"

                              payment.failed
                              │
              inventory ◀───── order.cancelled (payment_failed)
              reservation_released
              │
Order Service ◀─ order.cancelled
              └─▶ Notification: "Payment declined"
```

### 8.2 Order Cancellation — Compensation Chain

```
Customer requests cancel
│
▼
Order Service: order.cancelled
│
├──▶ Inventory Service: inventory.reservation_released
├──▶ Payment Service:   payment.authorization_voided (if pre-capture)
│                       payment.refunded (if post-capture)
├──▶ Fulfillment Service: fulfillment.cancelled (if pre-dispatch)
└──▶ Notification Service: "Your order has been cancelled"
```

### 8.3 Returns — Orchestration Saga

Complex resolution logic uses a central orchestrator (simpler to audit):

```
Returns Orchestrator
├── Step 1: return.authorized → generate RMA + shipping label
├── Step 2: Await return.received (webhook from WMS)
├── Step 3: Await return.inspected (condition from WMS)
├── Decision:
│     ├── Approved → trigger payment.refund + inventory.restock
│     ├── Rejected → notify customer, return to sender
│     └── Partial  → partial refund + dispose damaged items
└── Step 4: refund.processed → notify customer, close return
```

### 8.4 Idempotency Requirements

Every consumer MUST handle duplicate event delivery (Kafka at-least-once):

```
-- Idempotency table (each consumer maintains its own)
CREATE TABLE processed_events (
  event_id    UUID PRIMARY KEY,
  processed_at TIMESTAMPTZ DEFAULT NOW()
);

-- Consumer logic:
IF event_id NOT IN processed_events THEN
  process(event)
  INSERT INTO processed_events(event_id)
END IF
```

---

## 9. Strangler Fig Migration Plan

### Pre-Migration Prerequisites (Weeks 1–4)

```
┌───────────────────────────────────────────────────────────┐
│  PREREQUISITE CHECKLIST                                    │
│                                                            │
│  ✅ Deploy API Gateway in front of Sterling               │
│  ✅ Build Strangler Fig Router (feature-flag based)       │
│  ✅ Deploy Apache Kafka cluster (5 brokers, RF=3)         │
│  ✅ Build ACL skeleton — Sterling events → Kafka          │
│  ✅ Define event schemas (Avro) and Schema Registry       │
│  ✅ Set up Jaeger distributed tracing                     │
│  ✅ Set up consumer lag monitoring (Burrow/Grafana)       │
│  ✅ Agree on rollback procedure per phase                 │
└───────────────────────────────────────────────────────────┘
```

**Critical Rule**: Freeze Sterling — no new features in Sterling after go-live of API Gateway. All new features land in new services only.

---

### Phase 1 — Notification Service (Months 1–2)

**Extract first because**: Pure event consumer, zero bidirectional coupling, instant customer-visible improvement, proves Kafka + ACL patterns.

```
Before:                          After:
─────────────────                ──────────────────────────────────
Customer action                  Customer action
    │                                │
    ▼                                ▼
Sterling (sends email)           Sterling action
    │                                │
    └── Sterling notification        ▼
        engine (dated,           ACL publishes order event to Kafka
        no push support)             │
                                     ▼
                                 Notification Service
                                 (Email via SES/SendGrid,
                                  SMS via Twilio,
                                  Push via FCM/APNs,
                                  Rich templates, A/B testing)
```

**Exit criteria**: 100% of customer notifications flow through new service with zero degradation. Sterling notification module disabled.

---

### Phase 2 — Order Query / Read Side (Months 2–3)

**Extract second because**: High-volume (order status = ~60% of all OMS API traffic), read-only, no write-path risk, immediately reduces Oracle load.

```
Before:                          After:
─────────────────                ──────────────────────────────────
Customer: "Where's my order?"   Customer: "Where's my order?"
    │                                │
    ▼                                ▼
Sterling API → Oracle DB         Order Query Service
(shared write+read contention)   │
                                 ├── PostgreSQL Read Replica (live state)
                                 └── OpenSearch (order history, full-text)

                                 Sterling Oracle write path: unchanged
```

**Exit criteria**: Order status page latency p99 < 100ms (was 800ms+ via Sterling). 100% read traffic served by new query service.

---

### Phase 3 — Catalog Service (Months 3–5)

**Extract third because**: Read-heavy, minimal state, lowest coupling to order flow, unlocks independent pricing rule changes without Sterling deploys.

```
MongoDB + Elasticsearch replaces Oracle catalog tables.
Sterling becomes a catalog consumer (reads product data via Catalog API).
Product attribute schema changes no longer require Sterling redeploy.
```

**Exit criteria**: Product team can deploy pricing rule changes without touching Sterling. Oracle catalog tables archived.

---

### Phase 4 — Inventory / ATP Service (Months 5–8)

**Extract fourth because**: Sterling ATP is the #1 production bottleneck (Oracle contention, no Redis). High business value immediately.

```
Phase 4a (Month 5-6): Shadow Mode
  ├── New Inventory Service deployed, Redis + PostgreSQL live
  ├── ATP queries routed 0% to new service
  └── Shadow: both Sterling + new service answer; compare results

Phase 4b (Month 6-7): Canary Ramp
  ├── 10% of ATP reads → new service
  ├── Monitor discrepancies (reconciliation job alerts)
  └── Increment: 10% → 25% → 50% → 75% → 100%

Phase 4c (Month 7-8): Full Cutover
  └── 100% ATP reads + reservations → new service
      Sterling ATP module disabled
      Oracle inventory tables read-only (audit only)
```

**Rollback**: Feature flag flips Sterling ATP back to 100% in < 5 minutes.

---

### Phase 5 — Payment Service (Months 8–11)

**Extract fifth because**: Well-bounded (PSP is already external to Sterling), no dependency on Inventory/Fulfillment being new yet.

```
Before: Customer → Sterling → Sterling Payment Module → PSP
After:  Customer → Order Service (saga) → Payment Service → PSP (Stripe/Adyen)

Key work:
  ├── Implement idempotent payment processing (idempotency key = orderId + attempt)
  ├── Saga compensation: payment.failed → inventory.reservation_released
  ├── PCI-compliant PostgreSQL instance (network isolated)
  └── Reconciliation: nightly comparison with PSP settlement reports
```

**Exit criteria**: 100% of payment auth/capture/refund through new service. Sterling payment tables archived.

---

### Phase 6 — Fulfillment / DOM Service (Months 11–16)

**Extract sixth because**: Depends on stable Inventory (Phase 4). Sterling's DOM is the most complex rules engine — shadow mode mandatory.

```
Phase 6a: Rebuild DOM Rules
  ├── Migrate Sterling routing rules to new rules engine
  ├── Store routing rules in PostgreSQL (versionable, auditable)
  └── Redis cache for fast rule evaluation

Phase 6b: Shadow Mode (1 month minimum)
  ├── Both Sterling DOM and new DOM run on same order
  ├── Compare routing decisions: node selected, expected delivery date
  └── Log discrepancies, tune new DOM until match rate > 99.5%

Phase 6c: Canary by Region
  └── Cutover by store region or DC — not all at once
      Week 1: Southeast DC
      Week 3: Northeast DC
      Week 5: All DCs + stores
```

**Exit criteria**: Sterling DOM module disabled. All WMS integrations route through new Fulfillment Service.

---

### Phase 7 — Order Capture + Core OMS (Months 16–24)

**Extract last because**: Maximum Sterling coupling. By this phase, all integrations (Notifications, Inventory, Payment, Fulfillment) are owned by new services, making this extraction far simpler.

```
Phase 7a (Month 16-18): Order Write Service
  ├── New Order Service with PostgreSQL + Outbox pattern
  ├── Saga coordinator built-in (choreography for placement)
  └── Shadow: duplicate all order creates to new service, compare

Phase 7b (Month 18-20): eCommerce Cutover
  └── eCommerce channel (60% of volume) → new Order Service
      Sterling handles store/B2B channels still

Phase 7c (Month 20-22): Store + B2B Cutover
  └── POS + B2B channels → new Order Service
      Sterling = read-only legacy view only

Phase 7d (Month 22-24): Sterling Decommission
  ├── Oracle DB: archived to cold storage (regulatory retention)
  ├── Sterling licenses: non-renewed at next renewal
  └── ACL: deleted
```

### Migration Risk Matrix

| Phase | Risk | Mitigation |
|-------|------|-----------|
| 1 — Notifications | Low | Pure consumer, instant rollback |
| 2 — Order Query | Low | Read-only, Sterling write path unchanged |
| 3 — Catalog | Low | Read-heavy, no order flow dependency |
| 4 — Inventory ATP | Medium | Shadow mode + canary ramp + reconciliation job |
| 5 — Payment | Medium | Idempotency keys + PSP reconciliation |
| 6 — Fulfillment DOM | High | Shadow mode mandatory, region-by-region cutover |
| 7 — Order Capture | High | Shadow mode + eCommerce first + B2B last |

### Rollback Strategy

Every phase has a rollback that takes effect in < 5 minutes:
- API Gateway feature flag → re-route to Sterling
- No data loss: new service events are in Kafka (replayable)
- No schema breaking changes in Sterling during migration

---

## 10. Architecture Pros and Cons

### Pros

| Benefit | Detail |
|---------|--------|
| **Independent scaling** | Inventory Redis scales separately from Order PostgreSQL — no shared Oracle bottleneck |
| **Right database per domain** | Redis for ms ATP reads, PostgreSQL for ACID payment — no one-size-fits-all compromise |
| **Fault isolation** | Notification service outage does NOT affect order capture |
| **Complete audit trail** | Event sourcing: full replayable history; "what was the state of order X at 3pm?" is trivial |
| **Channel agnosticism** | New channels (social commerce, voice) plug into same Kafka bus |
| **Deployment velocity** | Inventory team deploys independently of Fulfillment team — no coordinated release train |
| **Testability** | Each service tested with event contract testing (Pact); no end-to-end Sterling deploy needed |
| **Cost optimization** | Scale only what needs scaling — during flash sales, scale Inventory + Order; not everything |

### Cons / Tradeoffs

| Tradeoff | Mitigation |
|----------|-----------|
| **Distributed transaction complexity** | Saga pattern with compensation events; no XA transactions needed |
| **Eventual consistency** | Order status may lag by seconds — UI must show "in progress" states gracefully |
| **Operational burden** | 8+ services, 5+ DB types, Kafka — invest in platform engineering team early |
| **Debugging across services** | Mandatory distributed tracing (Jaeger) from Day 1; correlationId in every event |
| **Data consistency across domains** | Outbox pattern + idempotency keys required in every service |
| **Learning curve** | Oracle/Sterling SQL teams must learn event-driven patterns — training investment |
| **Duplication during migration** | Some logic exists in both Sterling and new services during transition — manage with ACL |

---

## 11. Observability & Operational Concerns

### Mandatory Observability Stack

| Layer | Tool | Alert Threshold |
|-------|------|----------------|
| Distributed Tracing | Jaeger / Zipkin | Every order must be traceable end-to-end |
| Metrics | Prometheus + Grafana | Order acceptance rate < 99.9% → PagerDuty |
| Logs | ELK Stack (structured JSON) | ERROR rate > 0.1% → alert |
| Kafka Lag | Burrow / Confluent CC | Lag > 30s → warning; > 2min → critical |
| SLA Dashboard | Grafana | Fulfillment routing p99 < 500ms |
| Inventory Reconciliation | Custom job | Redis ↔ PostgreSQL drift > 5 units → alert |

### Golden Signals per Service

| Service | Latency SLA | Error Budget | Key Metric |
|---------|------------|-------------|-----------|
| Order Capture | p99 < 200ms | 99.95% | Order acceptance rate |
| Inventory ATP | p99 < 5ms | 99.99% | Reservation success rate |
| Payment | p99 < 2s | 99.99% | Authorization rate |
| Fulfillment Routing | p99 < 500ms | 99.9% | Fill rate % |
| Notification Delivery | p99 < 5s | 99.5% | Delivery rate |

### Data Consistency Guarantees

- **Order + Payment**: Strong consistency (PostgreSQL ACID, no eventual)
- **Inventory ATP**: Eventual consistency (Redis updated within 2 seconds of PostgreSQL)
- **Order Search**: Eventual consistency (Kafka lag < 5 seconds to Elasticsearch)
- **Analytics**: Batch eventually consistent (< 1 hour lag acceptable)

---

## 12. Decision Log

| Decision | Rationale | Alternative Considered | Rejected Because |
|----------|-----------|----------------------|-----------------|
| Kafka over RabbitMQ | Replay capability, partitioning, 7-day retention for audit | RabbitMQ | No replay; not suitable for event sourcing |
| Choreography Saga for order placement | Loose coupling, each service owns its compensation | Orchestration Saga | Central orchestrator becomes a bottleneck at 200+ orders/sec |
| Orchestration Saga for returns | Complex multi-step decision logic easier to audit | Choreography | Too many event chains; debugging returns errors is critical |
| Redis + PostgreSQL for Inventory | Sub-ms ATP + durable SoT | Pure PostgreSQL | PG at 300 orders/sec with ATP reads = lock contention |
| MongoDB for Catalog | Flexible product attributes | PostgreSQL + JSONB | JSONB queries slow at 100k+ product catalog with complex filters |
| Strangler Fig over Big Bang | Lower risk, business continuity, parallel validation | Big Bang rewrite | Big Bang = 18-month blackout, high failure risk |
| Extract Notifications first | Zero risk, proves Kafka infra | Extract Order first | Order is highest risk; build confidence on low-risk domain first |
| Outbox pattern for event publishing | Prevents dual-write lost events | Kafka transactional API | Simpler to operate; works with any PostgreSQL setup |
| ClickHouse for Analytics | Columnar, sub-second aggregation on billions of rows | Redshift | Open source; lower cost; faster for OLAP workloads |

---

*Architecture Owner: Platform Engineering*
*Last Updated: February 2026*
*Review Cadence: Per migration phase completion*
