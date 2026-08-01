# Financial Ledger System with PostgreSQL and S3 Archival

A production-quality financial transaction processor that guarantees **ACID compliance** via PostgreSQL and archives batch data to **MinIO** (S3-compatible object storage) using **Hive-style date partitioning** — a foundational Big Data Storage pattern.

---

## Architecture Overview

```
┌─────────────────────┐     ┌──────────────────────────┐     ┌─────────────────────────┐
│  Ingestion Tier     │     │  Compute / App Tier       │     │  Big Data Storage       │
│                     │     │                          │     │                         │
│  pending_           │────▶│  processor.py            │────▶│  MinIO (S3-Compatible)  │
│  transactions.csv   │     │  (Python ETL)            │     │  ledger-archive bucket  │
└─────────────────────┘     │         │                │     │  Hive Partitioned:      │
                            │         ▼                │     │  processed/             │
                            │  PostgreSQL DB           │     │  year=YYYY/             │
                            │  ┌──────────────────┐   │     │  month=MM/              │
                            │  │ accounts         │   │     │  day=DD/                │
                            │  │ CHECK(balance≥0) │   │     │  filename.csv           │
                            │  ├──────────────────┤   │     └─────────────────────────┘
                            │  │ ledger_          │   │
                            │  │ transactions     │   │
                            │  │ FK + CHECK       │   │
                            │  └──────────────────┘   │
                            └──────────────────────────┘
```

---

## Prerequisites

| Tool | Version | Purpose |
|------|---------|---------|
| Docker Desktop | ≥ 24.x | Run PostgreSQL + MinIO containers |
| Docker Compose | ≥ 2.x | Orchestrate multi-service environment |
| Python | ≥ 3.10 | Run the ETL processor |
| pip | ≥ 23.x | Install Python dependencies |

---

## Quick Start

### Step 1 – Clone and configure environment variables

```bash
git clone <repo-url>
cd Build-a-Financial-Ledger-System-with-PostgreSQL-and-S3-Archival

# Copy the example env file and edit if needed
copy .env.example .env
```

> **Note:** The default values in `.env.example` match the Docker Compose service configuration exactly. No edits are required for local development.

---

### Step 2 – Start the infrastructure

```bash
docker-compose up -d
```

This single command:
- Starts **PostgreSQL 15** on port `5432`
- Automatically runs `db_init/01_schema.sql` (creates tables + constraints)
- Automatically runs `db_init/02_seed.sql` (seeds 5 accounts)
- Starts **MinIO** on port `9000` (API) and `9001` (Console)

Verify both containers are healthy:

```bash
docker-compose ps
```

You should see `healthy` status for both `ledger_postgres` and `ledger_minio`.

---

### Step 3 – Install Python dependencies

```bash
# Create a virtual environment (recommended)
python -m venv .venv

# Activate it
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

---

### Step 4 – Run the Transaction Processor

```bash
# Process the default sample batch
python processor.py

# Or specify a custom CSV file path
python processor.py path/to/your/pending_transactions.csv
```

The processor will:
1. Read each row from the CSV
2. Execute the transfer **atomically** (BEGIN → UPDATE → UPDATE → INSERT → COMMIT)
3. Catch any constraint violations → ROLLBACK → log as `FAILED`
4. Archive the CSV to MinIO with Hive-style partitioning

**Expected output (with sample data):**
```
2024-10-15 10:30:00 [INFO] Loaded environment variables from .env
2024-10-15 10:30:00 [INFO] Parsed 5 transaction(s) from data/pending_transactions.csv
2024-10-15 10:30:00 [INFO] Connecting to PostgreSQL at localhost:5432 ...
2024-10-15 10:30:00 [INFO] [SUCCESS] tx_id=TXN-001 | $50.00  from account 101  →  account 102
2024-10-15 10:30:00 [WARNING] [FAILED]  tx_id=TXN-002 | CheckViolation: new row violates check constraint
2024-10-15 10:30:00 [INFO] [SUCCESS] tx_id=TXN-003 | $200.00  from account 104  →  account 105
2024-10-15 10:30:00 [WARNING] [FAILED]  tx_id=TXN-004 | CheckViolation: new row violates check constraint
2024-10-15 10:30:00 [INFO] [SUCCESS] tx_id=TXN-005 | $25.00  from account 102  →  account 104
2024-10-15 10:30:00 [INFO] Batch complete: 3 SUCCESS  |  2 FAILED  |  5 total
2024-10-15 10:30:00 [INFO] Archived file key: processed/year=2024/month=10/day=15/pending_transactions.csv
```

---

## Accessing the MinIO Console

After running the processor, inspect the archived files:

1. Open your browser and navigate to **[http://localhost:9001](http://localhost:9001)**
2. Log in with:
   - **Username:** `minioadmin`
   - **Password:** `minioadmin`
3. Navigate to **Object Browser** → **ledger-archive** bucket
4. Drill into the Hive partition path: `processed/year=YYYY/month=MM/day=DD/`
5. You will see your archived CSV file

---

## Verifying Data Integrity in PostgreSQL

Connect to the database and inspect results:

```bash
docker exec -it ledger_postgres psql -U ledger_admin -d financial_ledger
```

```sql
-- Check account balances after processing
SELECT account_id, account_name, balance FROM accounts ORDER BY account_id;

-- View the full transaction audit log
SELECT tx_id, from_account_id, to_account_id, amount, status, processed_at
FROM ledger_transactions
ORDER BY processed_at;

-- Count by status
SELECT status, COUNT(*) FROM ledger_transactions GROUP BY status;

-- Verify the CHECK constraint prevents overdrafts
-- This query should fail with a CHECK violation:
UPDATE accounts SET balance = -1.00 WHERE account_id = 101;
```

---

## Project Structure

```
.
├── docker-compose.yml          # Infrastructure-as-code (Postgres + MinIO)
├── .env.example                # Environment variable template (no secrets)
├── processor.py                # Main ETL processor (ACID + S3 archival)
├── requirements.txt            # Python dependencies
├── submission.json             # Evaluation metadata
├── README.md                   # This file
├── db_init/
│   ├── 01_schema.sql           # Table definitions + CHECK/FK constraints
│   └── 02_seed.sql             # Initial account data
└── data/
    └── pending_transactions.csv # Sample input batch (valid + invalid rows)
```

---

## Key Design Decisions

### Why `CHECK (balance >= 0)` in SQL instead of application code?

Application-level checks suffer from **race conditions**. If two Python scripts query the same balance simultaneously, both see `$100` and both approve a `$100` withdrawal — the database ends up at `-$100`. A database-level `CHECK` constraint enforces the rule **atomically** and is immune to concurrency issues.

### Why Hive-style partitioning in S3?

Big data query engines (Apache Spark, AWS Athena, Presto) parse folder names like `year=2024/month=10/day=15` as **virtual columns**. When an analyst queries `WHERE year = '2024' AND month = '10'`, the engine skips all other partition folders entirely — saving massive amounts of compute time and cost.

### Why explicit `ROLLBACK` instead of relying on auto-commit?

In auto-commit mode, each SQL statement is its own transaction. If the debit succeeds but the credit fails, money is **destroyed**. Explicit `BEGIN/COMMIT/ROLLBACK` ensures that either **both** operations succeed or **neither** takes effect — the "all or nothing" guarantee of Atomicity.

---

## Stopping the Environment

```bash
# Stop containers (preserves data volumes)
docker-compose down

# Stop and remove all data (full reset)
docker-compose down -v
```

---

## Environment Variables Reference

| Variable | Description | Default |
|----------|-------------|---------|
| `DB_HOST` | PostgreSQL hostname | `localhost` |
| `DB_PORT` | PostgreSQL port | `5432` |
| `DB_USER` | Database username | `ledger_admin` |
| `DB_PASSWORD` | Database password | `ledger_password` |
| `DB_NAME` | Database name | `financial_ledger` |
| `AWS_ACCESS_KEY_ID` | MinIO access key | `minioadmin` |
| `AWS_SECRET_ACCESS_KEY` | MinIO secret key | `minioadmin` |
| `AWS_ENDPOINT_URL` | MinIO API endpoint | `http://localhost:9000` |
| `S3_BUCKET_NAME` | Archive bucket name | `ledger-archive` |