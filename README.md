# Real-Time Payment Ledger & Reconciliation Engine

[![CI](https://github.com/tanachot-patjamras/payment-ledger-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/tanachot-patjamras/payment-ledger-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat&logo=python&logoColor=white)
![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=flat&logo=apachekafka&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat&logo=postgresql&logoColor=white)
![Pydantic](https://img.shields.io/badge/Pydantic-v2-E92063?style=flat&logo=pydantic&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-F46800?style=flat&logo=grafana&logoColor=white)
![Docker](https://img.shields.io/badge/Docker%20Compose-2496ED?style=flat&logo=docker&logoColor=white)
![Pytest](https://img.shields.io/badge/Pytest-0A9EDC?style=flat&logo=pytest&logoColor=white)
![Ruff](https://img.shields.io/badge/Ruff-Linted-D7FF64?style=flat&logo=ruff&logoColor=black)

A **production-grade, event-driven Double-Entry Payment Ledger & Bank Settlement Reconciliation Engine** (Kappa + Batch Reconciliation) built with **Apache Kafka (KRaft)**, **PostgreSQL 16**, **Python 3.12 (`uv`)**, and **Grafana**. Engineered to guarantee **Zero Financial Discrepancy (`SUM(signed_amount) = 0.00`)** under chaotic distributed failure modes: duplicate deliveries, out-of-order `REFUNDED` before `PAID`, malformed payloads, and transient database outages.

> **Key Chaos Benchmark Outcomes (11,840 Events):** **0.00 THB Global Ledger Checksum** · **296.6 events/sec Sustained** · **291/291 Out-of-Order Refunds Resolved** · **400 Duplicates Blocked & 300 DLQ Isolated** · **99.86% Reconciliation Match (0 False Positives)**

---

## 1. Operational Dashboard & Chaos Benchmark Results

### Live Operational Dashboard (Grafana)
![Grafana Operational Dashboard](docs/grafana_dashboard.png)

### Verified Benchmark (10,000 Base Payments / 11,840 Chaos Events)
Measured locally on Docker Desktop (Windows + WSL 2, single consumer worker — **296.6 events/sec**):

| Metric | Injected / Expected | Verified in PostgreSQL | Status |
| :--- | :---: | :---: | :---: |
| **Simulator Throughput** | 11,840 events | **21,694 events/sec** (0.55s) | ✅ |
| **Global Ledger Checksum (`SUM(signed_amount)`)** | `0.00` | **`0.00 THB`** | ✅ |
| **Settled `PAID` / `REFUNDED`** | `10,000` / `1,140` | **`10,000` / `1,140`** | ✅ |
| **Out-of-Order `pending_events`** | `291` pairs | **`RESOLVED = 291`, `PENDING = 0`** | ✅ |
| **Duplicates Blocked (`duplicate_events`)** | `400` | **`400`** | ✅ |
| **DLQ Isolated (`dead_letter_events`)** | `300` | **`300`** | ✅ |
| **Reconciliation Match Rate** | `8,852` matched | **99.86%** (`8,852` matched, `22,179,233.78 THB`) | ✅ |
| **Reconciliation Discrepancies** | `4` mismatch / `4` missing bank / `4` missing ledger | **`4` / `4` / `4` (0 false positives on 1,140 refunds)** | ✅ |

**Benchmark & Operational Takeaways:**
- **Zero-Drift Monetary Precision:** Zero `float` usage end-to-end — Python uses `Decimal` (`ROUND_HALF_UP` for 2% platform fee, `merchant_amount = amount - fee` to eliminate 1-satang drift) backed by PostgreSQL `NUMERIC(18, 2)`.
- **Chaos Resilience Without Data Loss:** All **291** out-of-order `REFUNDED` events parked safely and settled atomically upon `PAID` arrival (`PENDING = 0`, `REJECTED = 0`), while **400** duplicate replays and **300** malformed/invalid payloads were cleanly isolated without crashing or rolling back sibling events.
- **Exact Bank Settlement Audit:** SQL-aggregated reconciliation (`HAVING SUM(signed_amount) <> 0`) netted out all 1,140 refunded payments cleanly and caught 100% of injected `AMOUNT_MISMATCH`, `MISSING_IN_BANK`, and `MISSING_IN_LEDGER` records with SHA-256 file audit hashes.

---

## 2. System Architecture & Accounting Guarantees

```mermaid
flowchart LR
    SIM["Payment Simulator<br/>(Chaos Injection + CSV)"] -->|"key = payment_id<br/>(6 Partitions)"| KAFKA["Apache Kafka (KRaft)<br/>payment.events"]
    SIM -->|"Non-zero net +<br/>controlled discrepancies"| CSV["data/bank_settlement.csv"]

    KAFKA -->|"Micro-batch consume<br/>manual offset commit"| WORKER["Ledger Consumer Worker<br/>(Pydantic + Savepoints)"]
    WORKER -->|"Data / Business Error"| DLQ["Kafka DLQ<br/>payment.dlq"]
    WORKER -->|"ACID Double-Entry<br/>Append-Only + Zero-Sum Trigger"| PG["PostgreSQL 16<br/>Ledger / Pending / Dup / DLQ"]

    PG -->|"SQL HAVING SUM <> 0<br/>+ optional --since/--until"| RECON["Reconciliation Job<br/>(SHA-256 Audit)"]
    CSV --> RECON
    RECON -->|"Runs & Discrepancies"| PG

    PG -->|"Auto-provisioned<br/>3-Row Dashboard"| GRAFANA["Grafana 11.4<br/>(127.0.0.1:3000)"]
```

The engine is organized into five decoupled stages to enforce **strict accounting invariants, fault isolation, and auditability**:

1. **Chaos Event Producer (`src/simulator.py`):** Publishes payment streams keyed by `payment_id` across 6 Kafka partitions (`payment.events`) with configurable duplicates, out-of-order `REFUNDED` before `PAID`, and poison payloads, while generating a ground-truth `data/bank_settlement.csv` with controlled discrepancies.
2. **Micro-Batch Consumer & Savepoint Isolation (`src/consumer.py`):** Consumes micro-batches with `enable_auto_commit=False`, validates JSON/Pydantic v2 contracts in memory *before* opening a DB transaction, and executes each event inside a nested PostgreSQL `SAVEPOINT` so a single invalid event never rolls back valid siblings.
3. **Atomic Out-of-Order Resolution & Error Separation (`src/infra/db.py`, `src/infra/kafka_client.py`):** `REFUNDED` arriving before `PAID` parks in `pending_events` with its original `(kafka_partition, kafka_offset)` and settles atomically via `FOR UPDATE` when `PAID` arrives. Non-retryable data/business errors route to `payment.dlq` + `dead_letter_events`; transient DB/infra errors retry with exponential backoff (`0.5s`–`8.0s`) and never commit offsets or drop events to DLQ.
4. **Database-Enforced Accounting Invariants (`sql/init.sql`):**
   - `CHECK` constraint enforcing `DEBIT = +amount` and `CREDIT = -amount` (`NUMERIC(18, 2)`).
   - Append-only triggers blocking `UPDATE` and `DELETE` on `ledger_transactions` and `ledger_entries`.
   - `DEFERRABLE INITIALLY DEFERRED` constraint trigger verifying `SUM(signed_amount) = 0.00` per `tx_id` at `COMMIT`.
   - `UNIQUE (idempotency_key)` for safe replay deduplication + `UNIQUE (payment_id, event_type)` preventing double-pay/double-refund across distinct keys.
5. **Batch Reconciliation & Operational Boundaries (`src/reconcile.py`, `grafana/`):** Compares SQL-aggregated `CUSTOMER_CLEARING` net balances against `bank_settlement.csv` (recording SHA-256 `file_hash`, match rate, and exact `Decimal` diffs) and exposes an auto-provisioned 3-row Grafana dashboard. All Docker ports bind to `127.0.0.1` only, with `scram-sha-256` Postgres auth and parameterized SQL throughout.

### Architecture Trade-Offs (Local V1 vs Cloud Production V2)

| Dimension | Local V1 (This Repo) | Cloud Production (V2 Target) |
| :--- | :--- | :--- |
| **Kafka Cluster** | 1 KRaft broker (`RF=1`), `PLAINTEXT` on `127.0.0.1` | 3+ brokers (`RF=3`, `min.insync.replicas=2`), TLS + SASL/SCRAM |
| **Horizontal Scaling** | 6 partitions on `payment.events`; 1 worker (~296 eps over WSL 2 loopback) | Scale consumer group to 6+ pods (or increase partitions) for linear throughput |
| **Schema Governance** | Strict Pydantic v2 JSON contract | Confluent Schema Registry (Avro/Protobuf) with compatibility checks |
| **OLTP / OLAP Separation** | Indexed `created_at TIMESTAMPTZ`; Grafana queries Postgres directly | Monthly range partitioning + Debezium CDC / Read Replica → Data Warehouse for BI/DS |
| **Reconciliation & Currency** | Single-run CSV match, `THB`-only, flat 2% fee, full refunds | Daily T+1 cutoff handling, multi-currency FX clearing accounts, partial refunds |

---

## 3. Tech Stack

| Layer | Technologies | Role |
| --- | --- | --- |
| **Streaming & Messaging** | `Apache Kafka 3.9` (KRaft), `confluent-kafka` | 6-partition `payment.events` topic (`key=payment_id`), `payment.dlq`, manual offset commits |
| **Core Engine & Domain** | `Python 3.12`, `uv`, `Pydantic v2`, `Decimal`, `structlog` | Pure double-entry calculator (`ROUND_HALF_UP`), strict schema validation, JSON logging |
| **Database & Integrity** | `PostgreSQL 16`, `psycopg` v3 (`ConnectionPool`) | ACID ledger, `NUMERIC(18, 2)`, append-only & deferred zero-sum triggers, savepoint isolation |
| **Observability & Infra** | `Grafana 11.4`, `Docker Compose`, `Kafka UI` (optional) | Auto-provisioned 3-row operational dashboard and one-command local container stack |
| **Testing & Quality** | `pytest`, `mypy --strict`, `ruff` (incl. Bandit `S`), `GitHub Actions` | 27 unit + 6 E2E integration tests, strict static typing, security linting, automated CI |

---

## 4. Quickstart & Testing

### Prerequisites
- **Python 3.11+** (`3.12` recommended) and **[`uv`](https://docs.astral.sh/uv/)** for dependency management and CLI entrypoints
- **Docker Desktop** (**4 GB+ RAM** allocated) to run Kafka KRaft, PostgreSQL 16, and Grafana locally
- **Local `.env` file** copied from `.env.example` with local values set for `POSTGRES_PASSWORD` and `GRAFANA_ADMIN_PASSWORD` (never committed)

### Option A: Core Stack & End-to-End Pipeline (Recommended)
1. Clone the repository, configure `.env`, and start **Kafka KRaft + PostgreSQL 16 + Grafana**:
   ```powershell
   git clone https://github.com/tanachot-patjamras/payment-ledger-pipeline.git
   cd payment-ledger-pipeline

   Copy-Item .env.example .env
   # Edit .env and set local values for POSTGRES_PASSWORD and GRAFANA_ADMIN_PASSWORD

   docker compose up -d
   ```
2. Install Python dependencies with `uv`:
   ```powershell
   uv sync --all-extras
   ```
3. Run the micro-batch consumer, chaos simulator, and bank reconciliation job:
   ```powershell
   # Terminal 1: Start micro-batch consumer (Ctrl+C for graceful shutdown)
   uv run consume

   # Terminal 2: Publish 10,000 chaotic payments + generate data/bank_settlement.csv
   uv run simulate --count 10000

   # Run bank settlement reconciliation (optional --since / --until UTC window supported)
   uv run reconcile --file data/bank_settlement.csv
   ```
4. View the auto-provisioned Grafana dashboard locally at `http://127.0.0.1:3000/d/payment-ledger-overview` (sign in with `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` from `.env`).

### Option B: Enable Optional Kafka UI Profile
```powershell
# Launch Kafka UI on-demand (gated behind a profile to save RAM by default)
docker compose --profile ui up -d
```

### Testing & Data Quality
The project enforces static analysis, strict typing, pure domain unit tests, and end-to-end Docker integration tests against an isolated `payment_ledger_test` database:

```powershell
# 1. Lint (including Ruff Bandit security rules 'S') & format checks
uv run ruff check .
uv run ruff format --check .

# 2. Strict static type checking (mypy --strict + pydantic.mypy)
uv run mypy src tests

# 3. Run full test suite (27 unit tests + 6 E2E integration tests)
uv run pytest -v

# Or run unit tests only (zero external dependencies)
uv run pytest tests/unit -v --cov=src/domain
```

- **Database-Level Invariants:** Integration tests verify `SUM(signed_amount) = 0.00`, duplicate replay blocking, atomic out-of-order `REFUNDED → PAID` resolution, DLQ routing, append-only triggers blocking `UPDATE`/`DELETE`, and 100% reconciliation discrepancy detection.
- **Automated CI (`.github/workflows/ci.yml`):** Runs `ruff check`, `ruff format --check`, `mypy src tests`, and `pytest tests/unit --cov=src/domain` on every push and pull request.

---

## 5. Project Structure

```text
├── .github/workflows/
│   └── ci.yml                          # Ruff, format, mypy --strict, and unit tests with coverage
├── docs/
│   └── grafana_dashboard.png           # Auto-provisioned 3-row Grafana operational dashboard preview
├── grafana/
│   └── provisioning/
│       ├── datasources/postgres.yml    # Auto-provisioned PostgreSQL datasource
│       └── dashboards/
│           ├── dashboards.yml          # Dashboard provider config
│           └── ledger_overview.json    # 3-row Financial Integrity, TPS & Reconciliation dashboard
├── sql/
│   └── init.sql                        # Schema, NUMERIC(18,2), append-only & deferred zero-sum triggers
├── src/
│   ├── config.py                       # Typed pydantic-settings (.env) with SecretStr hygiene
│   ├── logging_config.py               # Structured JSON logging via structlog
│   ├── domain/
│   │   ├── schemas.py                  # Pydantic v2 event contracts + strict Decimal validation
│   │   └── ledger_service.py           # Pure double-entry math & state rules (zero I/O)
│   ├── infra/
│   │   ├── db.py                       # psycopg v3 ConnectionPool, savepoints & repositories
│   │   └── kafka_client.py             # Producer/Consumer wrappers + DLQ publisher
│   ├── simulator.py                    # Chaos event generator + bank_settlement.csv builder
│   ├── consumer.py                     # Micro-batch consumer loop + retry/backoff + graceful shutdown
│   └── reconcile.py                    # SQL-aggregated bank reconciliation job (SHA-256 audit)
├── tests/
│   ├── unit/
│   │   └── test_ledger_domain.py       # 27 unit tests (Decimal rounding, zero-sum, Pydantic rules)
│   └── integration/
│       ├── conftest.py                 # Isolated payment_ledger_test DB & Kafka fixtures
│       └── test_pipeline_e2e.py        # 6 E2E tests (chaos, idempotency, triggers, reconciliation)
├── .env.example                        # Environment & credentials template
├── SPEC.md                             # V1 engineering specification & capability map
├── docker-compose.yml                  # Kafka KRaft (6 partitions) + Postgres 16 + Grafana (+ Kafka UI)
├── pyproject.toml                      # Dependencies, CLI entrypoints, ruff, mypy & pytest config
└── uv.lock                             # Locked deterministic dependency graph
```
