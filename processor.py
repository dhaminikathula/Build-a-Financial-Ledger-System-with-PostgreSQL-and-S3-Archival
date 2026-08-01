#!/usr/bin/env python3
"""
processor.py – Financial Ledger ETL Processor
==============================================
Reads a batch of pending transactions from a CSV file, applies each transfer
atomically against PostgreSQL (ACID), then archives the processed file to
MinIO (S3-compatible object storage) using Hive-style date partitioning.

Usage:
    python processor.py [path/to/pending_transactions.csv]

If no argument is supplied, defaults to: data/pending_transactions.csv
"""

import csv
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

import boto3
import psycopg2
import psycopg2.errors
from botocore.exceptions import ClientError
from dotenv import load_dotenv

# ─────────────────────────────────────────────────────────────────────────────
# Logging Configuration
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Environment Variable Loading
# ─────────────────────────────────────────────────────────────────────────────
def load_env() -> None:
    """Load environment variables from a .env file if present."""
    env_path = Path(__file__).parent / ".env"
    if env_path.exists():
        load_dotenv(dotenv_path=env_path)
        logger.info("Loaded environment variables from .env")
    else:
        # Fall back to .env.example for local dev convenience
        example_path = Path(__file__).parent / ".env.example"
        if example_path.exists():
            load_dotenv(dotenv_path=example_path)
            logger.warning("No .env found – loaded from .env.example (dev mode)")


# ─────────────────────────────────────────────────────────────────────────────
# PostgreSQL Connection
# ─────────────────────────────────────────────────────────────────────────────
def get_db_connection() -> psycopg2.extensions.connection:
    """
    Establish a PostgreSQL connection using environment variables.
    autocommit=False (the default) means every operation belongs to a
    transaction that must be explicitly COMMIT-ted or ROLLBACK-ed.
    """
    conn = psycopg2.connect(
        host=os.environ["DB_HOST"],
        port=int(os.environ.get("DB_PORT", 5432)),
        user=os.environ["DB_USER"],
        password=os.environ["DB_PASSWORD"],
        dbname=os.environ["DB_NAME"],
    )
    conn.autocommit = False  # Explicit transaction control (ACID)
    return conn


# ─────────────────────────────────────────────────────────────────────────────
# CSV Parsing
# ─────────────────────────────────────────────────────────────────────────────
def read_transactions(csv_path: str) -> list[dict]:
    """
    Parse the CSV file and return a list of transaction dicts.

    Expected header row: tx_id, from_account, to_account, amount
    """
    transactions = []
    path = Path(csv_path)

    if not path.exists():
        logger.error("CSV file not found: %s", csv_path)
        sys.exit(1)

    with path.open(newline="", encoding="utf-8") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            transactions.append(
                {
                    "tx_id": row["tx_id"].strip(),
                    "from_account": int(row["from_account"].strip()),
                    "to_account": int(row["to_account"].strip()),
                    "amount": float(row["amount"].strip()),
                }
            )

    logger.info("Parsed %d transaction(s) from %s", len(transactions), csv_path)
    return transactions


# ─────────────────────────────────────────────────────────────────────────────
# Core ACID Transaction Processor
# ─────────────────────────────────────────────────────────────────────────────
def process_transaction(conn: psycopg2.extensions.connection, tx: dict) -> str:
    """
    Execute one financial transfer atomically.

    Flow:
      1. BEGIN  (implicit – autocommit is OFF)
      2. UPDATE accounts  SET balance = balance - amount  WHERE account_id = from_account
      3. UPDATE accounts  SET balance = balance + amount  WHERE account_id = to_account
      4. INSERT ledger_transactions  (status = 'SUCCESS')
      5. COMMIT

    On any database error (e.g. CHECK violation for balance < 0, FK violation):
      - ROLLBACK  (undoes steps 2-3, preserving data integrity)
      - New transaction: INSERT ledger_transactions (status = 'FAILED')
      - COMMIT

    Returns the final status string: 'SUCCESS' or 'FAILED'.
    """
    tx_id = tx["tx_id"]
    from_acct = tx["from_account"]
    to_acct = tx["to_account"]
    amount = tx["amount"]

    try:
        with conn.cursor() as cur:
            # ── Step 2: Deduct from sender ────────────────────────────────────
            cur.execute(
                """
                UPDATE accounts
                SET    balance = balance - %s
                WHERE  account_id = %s
                """,
                (amount, from_acct),
            )

            # ── Step 3: Credit receiver ───────────────────────────────────────
            cur.execute(
                """
                UPDATE accounts
                SET    balance = balance + %s
                WHERE  account_id = %s
                """,
                (amount, to_acct),
            )

            # ── Step 4: Log success in audit table ────────────────────────────
            cur.execute(
                """
                INSERT INTO ledger_transactions
                    (tx_id, from_account_id, to_account_id, amount, status)
                VALUES
                    (%s, %s, %s, %s, 'SUCCESS')
                """,
                (tx_id, from_acct, to_acct, amount),
            )

        # ── Step 5: Commit the atomic block ───────────────────────────────────
        conn.commit()
        logger.info(
            "[SUCCESS] tx_id=%s | $%.2f  from account %d  →  account %d",
            tx_id, amount, from_acct, to_acct,
        )
        return "SUCCESS"

    except (
        psycopg2.errors.CheckViolation,       # balance < 0 or amount <= 0
        psycopg2.errors.ForeignKeyViolation,  # non-existent account
        psycopg2.errors.UniqueViolation,      # duplicate tx_id
        psycopg2.Error,                       # any other DB error
    ) as exc:
        # ── ROLLBACK: undo all changes in this transaction block ──────────────
        conn.rollback()
        logger.warning(
            "[FAILED]  tx_id=%s | %s: %s",
            tx_id, type(exc).__name__, str(exc).strip(),
        )

        # ── Log the failure in a brand-new transaction ─────────────────────
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ledger_transactions
                        (tx_id, from_account_id, to_account_id, amount, status)
                    VALUES
                        (%s, %s, %s, %s, 'FAILED')
                    ON CONFLICT (tx_id) DO UPDATE
                        SET status = 'FAILED', processed_at = NOW()
                    """,
                    (tx_id, from_acct, to_acct, amount),
                )
            conn.commit()
        except psycopg2.Error as log_exc:
            conn.rollback()
            logger.error(
                "Could not log FAILED record for tx_id=%s: %s", tx_id, log_exc
            )

        return "FAILED"


# ─────────────────────────────────────────────────────────────────────────────
# MinIO / S3 Archival
# ─────────────────────────────────────────────────────────────────────────────
def get_s3_client() -> boto3.client:
    """
    Return a boto3 S3 client configured to talk to MinIO.
    MinIO is 100% S3-protocol-compatible; only the endpoint_url differs.
    """
    return boto3.client(
        "s3",
        endpoint_url=os.environ["AWS_ENDPOINT_URL"],
        aws_access_key_id=os.environ["AWS_ACCESS_KEY_ID"],
        aws_secret_access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
        # MinIO on localhost does not use SSL by default
        region_name="us-east-1",
    )


def ensure_bucket(s3_client, bucket_name: str) -> None:
    """
    Create the S3/MinIO bucket if it does not already exist.
    This makes the pipeline self-healing – no manual bucket creation required.
    """
    try:
        s3_client.head_bucket(Bucket=bucket_name)
        logger.info("Bucket '%s' already exists.", bucket_name)
    except ClientError as exc:
        error_code = exc.response["Error"]["Code"]
        if error_code in ("404", "NoSuchBucket"):
            s3_client.create_bucket(Bucket=bucket_name)
            logger.info("Created bucket '%s'.", bucket_name)
        else:
            raise


def archive_to_s3(csv_path: str) -> str:
    """
    Upload the processed CSV to MinIO using Hive-style date partitioning.

    Partition key format:
        processed/year=YYYY/month=MM/day=DD/<filename>

    This partitioned structure enables distributed query engines (Spark, Athena)
    to prune irrelevant date partitions and scan only what is needed.

    Returns the full S3 object key that was uploaded.
    """
    s3_client = get_s3_client()
    bucket_name = os.environ.get("S3_BUCKET_NAME", "ledger-archive")

    # Ensure the target bucket exists before attempting the upload
    ensure_bucket(s3_client, bucket_name)

    # Build the Hive-style partitioned key based on today's UTC date
    now = datetime.now(tz=timezone.utc)
    filename = Path(csv_path).name
    object_key = (
        f"processed/"
        f"year={now.year:04d}/"
        f"month={now.month:02d}/"
        f"day={now.day:02d}/"
        f"{filename}"
    )

    logger.info(
        "Archiving '%s'  →  s3://%s/%s", csv_path, bucket_name, object_key
    )
    s3_client.upload_file(csv_path, bucket_name, object_key)
    logger.info(
        "Archive complete: s3://%s/%s", bucket_name, object_key
    )

    return object_key


# ─────────────────────────────────────────────────────────────────────────────
# Main Entry Point
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    # Load environment variables first
    load_env()

    # Resolve CSV path: CLI argument → default location
    if len(sys.argv) >= 2:
        csv_path = sys.argv[1]
    else:
        csv_path = str(Path(__file__).parent / "data" / "pending_transactions.csv")

    logger.info("=== Financial Ledger Processor Starting ===")
    logger.info("Input file: %s", csv_path)

    # Parse the batch of transactions
    transactions = read_transactions(csv_path)

    # Connect to PostgreSQL
    logger.info("Connecting to PostgreSQL at %s:%s ...",
                os.environ.get("DB_HOST"), os.environ.get("DB_PORT", 5432))
    conn = get_db_connection()

    # Process every transaction with full ACID guarantees
    results = {"SUCCESS": 0, "FAILED": 0}
    for tx in transactions:
        status = process_transaction(conn, tx)
        results[status] += 1

    conn.close()

    # Summary
    logger.info("─" * 60)
    logger.info(
        "Batch complete: %d SUCCESS  |  %d FAILED  |  %d total",
        results["SUCCESS"], results["FAILED"], len(transactions),
    )
    logger.info("─" * 60)

    # Archive processed CSV to MinIO with Hive-style partitioning
    logger.info("=== Starting S3 Archival Phase ===")
    object_key = archive_to_s3(csv_path)
    logger.info("=== Pipeline Complete ===")
    logger.info("Archived file key: %s", object_key)


if __name__ == "__main__":
    main()
