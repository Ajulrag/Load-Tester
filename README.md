# Submission API with Live Aggregation

A locally runnable backend system demonstrating:
- **Concurrency-safe idempotency** (`UNIQUE` index + atomic `INSERT` / `ER_DUP_ENTRY` handling — no check-then-insert races)
- **Event streaming** to **Redpanda** (Kafka-API compatible) only for newly created records
- **Real-time hourly aggregation** with **Apache Flink SQL** (1-hour tumbling window with early-fire updates + JDBC `UPSERT` sink + RocksDB checkpointing)
- **High-concurrency load testing** (`100,000` requests: `80,000` unique + `20,000` shuffled duplicates)

---

## Architecture

```text
Client / load-test.ts
        │
        │  POST /submissions
        ▼
  Node.js + Express API (src/)
    ├── 1. Validate with Zod (400 on error)
    ├── 2. Atomic INSERT into MySQL `submissions`
    │       ├── ER_DUP_ENTRY -> SELECT existing -> 200 OK (X-Duplicate: true)
    │       │                   (NO Kafka publish)
    │       └── Inserted     -> 3. Publish event to Redpanda topic `submissions`
    │                           -> 201 Created (X-Duplicate: false)
    │
    └── Redpanda (`submissions`, 3 partitions)
            │
            ▼
      Apache Flink 1.19 (RocksDB + 10s checkpoints)
        - 1-hour TUMBLE window (UTC) with 2s early-fire
        - JDBC UPSERT sink (`PRIMARY KEY (form_id, window_start)`)
            │
            ▼
      MySQL `form_hourly_counts`  ◄── GET /forms/:form_id/stats
```

---

## Project Structure

```text
.
├── docker-compose.yml              # MySQL 8, Redpanda, Flink JM/TM, SQL submitter
├── init.sql                        # submissions + form_hourly_counts DDL & indexes
├── .env.example                    # Environment configuration template
├── package.json                    # Scripts: dev, build, start, typecheck, load-test
├── tsconfig.json                   # Strict TypeScript config
├── flink/
│   ├── Dockerfile                  # Flink 1.19 + Kafka, JDBC, and MySQL JARs
│   └── aggregate.sql               # Flink SQL streaming pipeline
├── scripts/
│   └── load-test.ts                # 100k load test (80k unique + 20k duplicates)
└── src/
    ├── config.ts                   # Zod-validated env config
    ├── db.ts                       # mysql2/promise connection pool (UTC)
    ├── kafka.ts                    # kafkajs idempotent producer
    ├── schemas.ts                  # Zod request/param/query schemas
    ├── types.ts                    # Shared TypeScript interfaces
    ├── repositories/
    │   └── submission.repo.ts      # Atomic INSERT, dup lookup, pagination, stats
    ├── services/
    │   └── submission.service.ts   # Business logic & conditional Kafka publish
    ├── routes/
    │   └── submissions.routes.ts   # Express routes
    ├── middleware/
    │   └── error-handler.ts        # 404 & centralized error handler
    ├── app.ts                      # Express app factory
    └── index.ts                    # Server startup & graceful shutdown
```

---

## Quick Start

### 1. Start Infrastructure (MySQL, Redpanda, Flink)

```powershell
Copy-Item .env.example .env
docker compose up -d --build
```

Verify containers and that the SQL job submitted cleanly:

```powershell
docker compose ps
docker compose logs flink-sql-submitter
```

- **Flink Web UI:** http://localhost:8081 (you should see `submissions-hourly-aggregation` in `RUNNING` state)
- **Redpanda Kafka API (host):** `localhost:9092`
- **MySQL 8 (host):** `127.0.0.1:3307` (`appuser` / `apppassword`, DB: `submissions_db`) — mapped from container port `3306` to avoid clashing with a local MySQL install

### 2. Install Dependencies & Run the API

```powershell
npm install
npm run dev
```

Or build and run production JS:

```powershell
npm run build
npm start
```

### 3. Quick Smoke Test (Optional)

```powershell
# First call -> 201 Created, X-Duplicate: false (publishes to Kafka)
curl.exe -i -X POST http://localhost:3000/submissions `
  -H "Content-Type: application/json" `
  -d '{\"form_id\":\"contact-form\",\"idempotency_key\":\"smoke-1\",\"email\":\"user@example.com\",\"data\":{\"name\":\"John\",\"message\":\"Hello\"}}'

# Replay same idempotency_key -> 200 OK, X-Duplicate: true (NOT published to Kafka)
curl.exe -i -X POST http://localhost:3000/submissions `
  -H "Content-Type: application/json" `
  -d '{\"form_id\":\"contact-form\",\"idempotency_key\":\"smoke-1\",\"email\":\"user@example.com\",\"data\":{\"name\":\"John\",\"message\":\"Hello\"}}'

# Invalid payload -> 400 Bad Request with Zod details
curl.exe -i -X POST http://localhost:3000/submissions `
  -H "Content-Type: application/json" `
  -d '{\"form_id\":\"\",\"idempotency_key\":\"\",\"email\":\"not-an-email\"}'

# Paginated submissions (10 per page)
curl.exe "http://localhost:3000/forms/contact-form/submissions?page=1"
```

### 4. Run the 100,000-Request Load Test

```powershell
npm run load-test
```

Optional overrides (useful for quick dry runs):

```powershell
npm run load-test -- --total 10000 --unique 8000 --concurrency 50
```

By default it sends **100,000** requests (**80,000** unique + **20,000** shuffled duplicates across `contact-form`, `signup-form`, and `feedback-form`) with **64** concurrent workers using pooled HTTP keep-alive connections (`undici.Agent`), and verifies:
- `201 Created` == `80,000`
- `200 OK` (`X-Duplicate: true` / `duplicate: true`) == `20,000`
- Errors == `0`

### 5. Verify Live Flink Counts

Query the API helper endpoint for each form:

```powershell
curl.exe http://localhost:3000/forms/contact-form/stats
curl.exe http://localhost:3000/forms/signup-form/stats
curl.exe http://localhost:3000/forms/feedback-form/stats
```

Cross-check directly inside MySQL (raw rows vs Flink aggregated counts should match!):

```powershell
docker exec -it submissions-mysql mysql -uappuser -papppassword submissions_db -e `
  "SELECT form_id, COUNT(*) AS raw_count FROM submissions GROUP BY form_id ORDER BY form_id;
   SELECT form_id, window_start, window_end, submission_count FROM form_hourly_counts ORDER BY window_start DESC, form_id;"
```

You can also inspect live job metrics, backpressure, and completed checkpoints in the **Flink Web UI** at http://localhost:8081 → *Running Jobs* → `submissions-hourly-aggregation` → *Checkpoints*.

---

## Demonstrating Flink Crash Recovery (Checkpointing)

Flink is configured with:
- **State backend:** `rocksdb` (incremental checkpoints)
- **Checkpoint storage:** `file:///opt/flink/checkpoints` (mounted Docker volume shared by JobManager and TaskManager)
- **Interval / Mode:** `10s`, `EXACTLY_ONCE`
- **Externalized retention:** `RETAIN_ON_CANCELLATION`
- **Sink semantics:** `PRIMARY KEY (form_id, window_start) NOT ENFORCED` (MySQL `INSERT ... ON DUPLICATE KEY UPDATE`)

### Option A: Simulate a TaskManager Crash (Automatic Recovery)

1. Confirm at least one checkpoint has completed in **Flink Web UI → Checkpoints**.
2. Kill the TaskManager container while sending traffic (or right after a batch):
   ```powershell
   docker kill submissions-flink-taskmanager
   docker start submissions-flink-taskmanager
   ```
3. Watch Flink automatically restore the job from the latest checkpoint (fixed-delay restart strategy), resume reading Kafka offsets from the checkpoint position, and keep the counts in `form_hourly_counts` **exact** (no lost or double-counted events).

### Option B: Manual Stop with Savepoint / Retained Checkpoint

1. List running jobs and trigger a savepoint while stopping:
   ```powershell
   docker exec submissions-flink-jobmanager /opt/flink/bin/flink list
   docker exec submissions-flink-jobmanager /opt/flink/bin/flink stop --savepointPath /opt/flink/savepoints <JOB_ID>
   ```
2. Submit again referencing the saved checkpoint/savepoint path (or let `flink-sql-submitter` restart with `execution.savepoint.path` set) and compare `SUM(submission_count)` in `form_hourly_counts` with `COUNT(*)` in `submissions`.

---

## Key Interview Talking Points

- **Why direct `INSERT` + `ER_DUP_ENTRY` instead of `SELECT` then `INSERT`?**
  Prevents the classic TOCTOU race condition under high concurrency while saving a round trip on the happy path.
- **Why composite index `(form_id, created_at DESC, id DESC)`?**
  Satisfies `WHERE form_id = ? ORDER BY created_at DESC, id DESC LIMIT 10 OFFSET ?` with zero filesort, breaks ties deterministically on `id`, and doubles as a covering index for `COUNT(*)`.
- **Why NOT publish duplicates to Kafka?**
  Prevents inflating Flink's `COUNT(*)` stream aggregation and avoids wasting broker/CPU bandwidth.
- **Why key Kafka messages by `idempotency_key` instead of `form_id`?**
  Uniform distribution across all 3 partitions prevents hot-partition skew during bursts; strict per-form ordering isn't required for commutative hourly counts.
- **What about the dual-write problem (MySQL commit succeeds, Kafka publish fails)?**
  In production, wrap the submission insert and an `outbox` event row inside one MySQL transaction and relay events asynchronously using Debezium CDC or a polling worker (**Transactional Outbox pattern**).
- **Why early-fire + JDBC `UPSERT` in Flink?**
  Pure tumbling windows wait until the watermark crosses the end of the hour before emitting. Early-fire emits intermediate counts every 2s for live visibility, and `PRIMARY KEY (form_id, window_start) NOT ENFORCED` ensures MySQL updates the row in place with `ON DUPLICATE KEY UPDATE` instead of duplicating it.
- **Why `UTC` everywhere?**
  `DB` (`TZ: UTC`), `mysql2` (`timezone: 'Z'`), API ISO strings (`Z`), and Flink (`table.local-time-zone = 'UTC'`) eliminate timezone-shift bugs around hour boundaries.

---

## Cleanup

```powershell
docker compose down -v
```
