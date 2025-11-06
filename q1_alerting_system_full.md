# Q1 — Design Alerting System for Stocks/Options (Interview-style)

**Context / One-liner:**  
Users register alerts on financial instruments (e.g., “notify me when AAPL > $100” or “alert if GOOGL drops below $40”).  
The system ingests a continuous market data feed and must evaluate rules in near real-time, then deliver notifications (webhook/push/email).

---

## 1) Interview-style opening (what I would say aloud)
> "Thanks — before proposing a design, I'll clarify scope and SLOs, then present a high-level architecture, deep-dive into the rule-evaluation subsystem, show a sequence of events for a registered alert, present back-of-the-envelope capacity estimates, discuss CAP and trade-offs, and finish with an MVP and monitoring plan."

**Assumptions (if interviewer doesn't specify):**
- ~1,000,000 active users, ~100,000 symbols.
- Peak market feed: **500k messages/sec**, average size **1 KB** per message.
- Notification latency target: **≤100 ms** (for critical alerts) / soft real-time acceptable in many cases.
- Persistence/ audit: matched events retained for **30 days** in cold storage.
- Multi-region: optional — assume single-region with DR as later feature.

---

## 2) Clarifying questions I would ask
1. Which alert types are supported? (price thresholds, volume spikes, technical indicators)
2. What is the required latency SLA (p50, p95, p99)?
3. Exactly how many alerts per user or total alerts expected? Burstiness?
4. Delivery channels and retry/backoff expectations (webhook/push/email/SMS)?
5. Compliance/audit retention requirements; GDPR concerns?

---

## 3) High-Level Design (HLD)
I start with the canonical pipeline:  
**Client → API Gateway → Ingestion → Streaming (Kafka) → Stateful Processor/Rule Engine → Notification Service → Downstream Delivery**

### Mermaid: HLD block diagram
```mermaid
flowchart TD
  subgraph Clients
    A[User Apps / Programmatic Clients]
  end

  A -->|POST /alerts| B[API Gateway<br/>(Auth, Rate-limit)]
  B --> C[Alerts Service<br/>(Validate, Persist)]
  C --> D[Kafka Topic(s)<br/>(partition by symbol shard)]
  D --> E[Stateful Processor / Rule Engine<br/>(Flink / Kafka Streams)]
  E --> F[Notification Service<br/>(webhook/push/email)]
  E --> G[Hot Store<br/>(Redis / Cassandra)]
  E --> H[Cold Store<br/>(S3 / Parquet for audit)]
```

**Notes:**
- Kafka topics partitioned by **symbol shard** to distribute processing evenly across consumers.  
- Use **consumer groups** so processors scale horizontally.  
- The **alerts service** stores rule metadata (user, condition, callback) in an OLTP DB for management and in a hot-store index for fast reads.  
- Processors keep local/remote state stores (RocksDB/Flink state) for windowed or stateful evaluations and use checkpointing for fault recovery (exactly-once where needed).

---

## 4) Data Flow & Sequence (Mermaid sequence diagram)
Here’s the sequence from **registering an alert** to delivering a notification when a market tick matches the rule:

```mermaid
sequenceDiagram
  participant U as User(Client)
  participant API as API Gateway
  participant S as Alerts Service (DB)
  participant K as Kafka (Topic: symbol_shard)
  participant P as Processor (Rule Engine)
  participant N as Notification Service

  U->>API: POST /v1/alerts {user_id, symbol, condition, threshold, callback, idempotency_key}
  API->>S: persist(alert) -> returns alert_id
  API->>U: 201 Created (alert_id)
  Note over K,P: Market feed produces ticks into Kafka (by symbol shard)
  K->>P: deliver tick to consumer
  P->>P: evaluate rules for symbol (load matching alerts from state/hot store)
  alt rule matched
    P->>N: send notification payload (alert_id, user, symbol, price, timestamp)
    N->>User: deliver (webhook/push/email), retry/backoff on failure
    P->>H: log matched event to cold store (S3) for audit
  end
```

**Important:**  
Ack to client on API persists only after durable write (either DB or Kafka produce) to ensure the alert won't be lost.  
We enforce idempotency using `idempotency_key` + dedupe store (Redis) for safe retries.

---

## 5) Low-Level Design (LLD) — APIs, DB schema, internals

### API design (examples)
**Register alert**
```
POST /v1/alerts
Body:
{
  "user_id": "u-123",
  "symbol": "AAPL",
  "condition": "PRICE_GT",
  "threshold": 150.00,
  "callback": {"type":"webhook","url":"https://..."},
  "idempotency_key": "uuid-v4"
}
Response: 201 Created { "alert_id": "a-456" }
```

**List alerts**
```
GET /v1/alerts?user_id=u-123
Response: [{alert...}, ...]
```

**Delete alert**
```
DELETE /v1/alerts/{alert_id}
```

### Database schema (suggested)
**Table: alerts (primary OLTP)**
- `alert_id` UUID PK  
- `user_id` UUID  
- `symbol` VARCHAR  
- `condition_type` ENUM ('PRICE_GT','PRICE_LT','VOLUME_GT'...)  
- `threshold` NUMERIC  
- `callback_type` ENUM ('webhook','push','email')  
- `callback_endpoint` TEXT  
- `status` ENUM ('ACTIVE','DISABLED','DELETED')  
- `created_at`, `updated_at` TIMESTAMPS  
- `idempotency_key` VARCHAR NULLABLE  

**Hot-state (Redis / Cassandra)**
- Key: `symbol:${symbol}:alerts` → List/Set of relevant alert_ids or rule indices.

**Cold storage (S3 Parquet)**
- Raw ticks (partitioned by date/symbol).  
- Matched events for audit/replay.

### Processor internals — Rule Evaluation Engine
- **Partitioning:** processors subscribe to partitions; partition ownership based on Kafka consumer group.  
- **State management:** RocksDB/Flink keyed state for per-symbol rule indices and sliding-window aggregates.  
- **Windowing:** for temporal rules (e.g., “5-min avg > X”), use tumbling/sliding windows and event-time processing with watermarking.  
- **Fault tolerance:** checkpointing & offset commits; replay from Kafka on recovery.  
- **Exactly-once:** use Kafka transactions or idempotent delivery.  

---

## 6) Back-of-the-Envelope (BOE) Calculations
- Peak ingest = `500k msgs/sec` × `1 KB` = **500 MB/s (~1.8 TB/hr)**  
- Kafka 3x replication = **5.4 TB/hr → 129 TB/day**  
- Each processor handles `50k msgs/sec` → need **10 processors**  
- Redis hot store: ~200 bytes per alert × 1M alerts = 200MB raw (~1GB with overhead)  
- Notification throughput: 10% trigger rate → 50k notifications/sec  

---

## 7) Trade-offs & CAP theorem
**CAP:**  
In network partitions, choose between Consistency (C) and Availability (A).  

- **Notifications pipeline:** choose **AP** (Availability + Partition tolerance) for timely alerts; eventual consistency acceptable.  
- **Ledger/order-book:** choose **CP** (Consistency + Partition tolerance).  
- **Latency vs Durability:** optimize per pipeline — Kafka durable writes vs in-memory speed.

**Other trade-offs**
- Kafka durable streams vs direct queue simplicity.  
- Stateful vs stateless processing: stateful provides low latency, but higher operational complexity.

---

## 8) Monitoring, SLOs, & Operations
**Metrics:** ingestion rate, consumer lag, p95 latency, success rate, DLQ size.  
**Tracing:** distributed spans from tick → notification.  
**Alerts:** lag threshold, DLQ growth, failure spikes.  
**DR:** Kafka replication across AZs, Flink checkpoint restore, S3 replay.

---

## 9) MVP (2–4 weeks)
1. API + DB schema + in-memory alert evaluation prototype.  
2. Integrate Kafka for durable ingestion; build single consumer rule evaluator.  
3. Add Notification service (webhook + retries).  
4. Add monitoring, retries, and deploy canaries; scale out.

---

## 10) Wrap-up
> "I'd design this as a Kafka-based streaming system with stateful processors, ensuring durable ingestion, partitioned processing, and reliable notification delivery.  
Instrumentation, backpressure control, and idempotency are essential for production readiness."

---

*End of Q1 Design Document*
