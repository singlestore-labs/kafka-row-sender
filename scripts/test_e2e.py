#!/usr/bin/env python3
"""End-to-end test for kafka-row-sender.

This script:
1. Creates the test database and tables
2. Inserts sample rows into the source table
3. Runs the kafka-row-sender briefly
4. Verifies messages arrived in Kafka
5. Cleans up
"""

import json
import os
import signal
import subprocess
import sys
import time
from typing import Any

import singlestoredb as s2
from confluent_kafka import Consumer

# Test configuration
DB_HOST = "localhost"
DB_PORT = 3306
DB_USER = "root"
DB_PASSWORD = "test_password"
DB_NAME = "test_kafka_row_sender"
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "test-orders"
NUM_TEST_ROWS = 10


def wait_for_services() -> None:
    """Wait for SingleStoreDB and Kafka to be ready."""
    print("Waiting for SingleStoreDB...")
    for _ in range(60):
        try:
            conn = s2.connect(host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD)
            conn.close()
            print("  SingleStoreDB is ready!")
            break
        except Exception:
            time.sleep(1)
    else:
        print("  ERROR: SingleStoreDB not ready after 60s")
        sys.exit(1)

    print("Waiting for Kafka...")
    for _ in range(60):
        try:
            consumer = Consumer(
                {
                    "bootstrap.servers": KAFKA_BOOTSTRAP,
                    "group.id": "test-wait",
                    "session.timeout.ms": 6000,
                }
            )
            consumer.list_topics(timeout=5)
            consumer.close()
            print("  Kafka is ready!")
            break
        except Exception:
            time.sleep(1)
    else:
        print("  ERROR: Kafka not ready after 60s")
        sys.exit(1)


def setup_database() -> None:
    """Create test database and tables."""
    print("Setting up database...")
    conn = s2.connect(host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD)
    cursor = conn.cursor()

    # Create database
    cursor.execute(f"DROP DATABASE IF EXISTS {DB_NAME}")
    cursor.execute(f"CREATE DATABASE {DB_NAME}")
    cursor.execute(f"USE {DB_NAME}")

    # Create source table
    cursor.execute("""
        CREATE TABLE orders (
            WatermarkId BIGINT AUTO_INCREMENT PRIMARY KEY,
            customer_id INT NOT NULL,
            amount DECIMAL(10,2) NOT NULL,
            created_at DATETIME DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # Create outbox infrastructure tables
    # Using rowstore for transactional workload
    cursor.execute("""
        CREATE ROWSTORE TABLE kafka_row_sender_watermark (
            source_table VARCHAR(255) NOT NULL PRIMARY KEY,
            last_watermark_id BIGINT NOT NULL DEFAULT 0,
            updated_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
        )
    """)

    # Use rowstore for transactional workload
    # Primary key on (source_table, source_watermark_id) ensures uniqueness
    cursor.execute("""
        CREATE ROWSTORE TABLE kafka_row_sender_outbox (
            source_table VARCHAR(255) NOT NULL,
            source_watermark_id BIGINT NOT NULL,
            kafka_topic VARCHAR(255) NOT NULL,
            kafka_key VARCHAR(255),
            payload JSON NOT NULL,
            created_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6),
            retry_count INT NOT NULL DEFAULT 0,
            last_error TEXT,
            PRIMARY KEY (source_table, source_watermark_id),
            KEY idx_created_at (created_at)
        )
    """)

    conn.commit()
    cursor.close()
    conn.close()
    print(f"  Created database '{DB_NAME}' with tables")


def insert_test_data() -> None:
    """Insert test rows into the source table."""
    print(f"Inserting {NUM_TEST_ROWS} test rows...")
    conn = s2.connect(
        host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD, database=DB_NAME
    )
    cursor = conn.cursor()

    for i in range(NUM_TEST_ROWS):
        cursor.execute(
            "INSERT INTO orders (customer_id, amount) VALUES (%s, %s)",
            (100 + i, 10.00 + i),
        )

    conn.commit()
    cursor.close()
    conn.close()
    print(f"  Inserted {NUM_TEST_ROWS} orders")


def run_kafka_row_sender(duration_seconds: int) -> subprocess.Popen[str]:
    """Run kafka-row-sender for a specified duration."""
    env = os.environ.copy()
    env.update(
        {
            "KAFKA_ROW_SENDER_DB_HOST": DB_HOST,
            "KAFKA_ROW_SENDER_DB_PORT": str(DB_PORT),
            "KAFKA_ROW_SENDER_DB_USER": DB_USER,
            "KAFKA_ROW_SENDER_DB_PASSWORD": DB_PASSWORD,
            "KAFKA_ROW_SENDER_DB_NAME": DB_NAME,
            "KAFKA_ROW_SENDER_SOURCE_TABLE": "orders",
            "KAFKA_ROW_SENDER_SOURCE_WATERMARK_COLUMN": "WatermarkId",
            "KAFKA_ROW_SENDER_KAFKA_BOOTSTRAP_SERVERS": KAFKA_BOOTSTRAP,
            "KAFKA_ROW_SENDER_KAFKA_TOPIC": KAFKA_TOPIC,
            "KAFKA_ROW_SENDER_KAFKA_KEY_COLUMN": "customer_id",
            "KAFKA_ROW_SENDER_OUTBOX_WRITER_POLL_INTERVAL": "0.5",
            "KAFKA_ROW_SENDER_KAFKA_SENDER_POLL_INTERVAL": "0.5",
        }
    )

    print(f"Starting kafka-row-sender for {duration_seconds}s...")
    proc = subprocess.Popen(
        ["uv", "run", "kafka-row-sender"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    return proc


def consume_messages(timeout_seconds: int) -> list[dict[str, Any]]:
    """Consume messages from Kafka topic."""
    print(f"Consuming messages from '{KAFKA_TOPIC}'...")
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "test-consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe([KAFKA_TOPIC])

    messages = []
    start_time = time.time()

    while time.time() - start_time < timeout_seconds:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print(f"  Consumer error: {msg.error()}")
            continue

        try:
            value = json.loads(msg.value().decode("utf-8"))
            messages.append(value)
            watermark_id = value.get("WatermarkId")
            customer_id = value.get("customer_id")
            print(f"  Received: WatermarkId={watermark_id}, customer_id={customer_id}")
        except Exception as e:
            print(f"  Failed to parse message: {e}")

        # Exit early if we got all messages
        if len(messages) >= NUM_TEST_ROWS:
            break

    consumer.close()
    return messages


def verify_results(messages: list[dict[str, Any]]) -> bool:
    """Verify all messages were received correctly."""
    print("\nVerifying results...")

    if len(messages) != NUM_TEST_ROWS:
        print(f"  FAIL: Expected {NUM_TEST_ROWS} messages, got {len(messages)}")
        return False

    # Check for duplicates
    watermark_ids = [m.get("WatermarkId") for m in messages]
    if len(watermark_ids) != len(set(watermark_ids)):
        print("  FAIL: Duplicate messages detected")
        return False

    # Check all expected IDs present
    expected_ids = set(range(1, NUM_TEST_ROWS + 1))
    actual_ids = set(watermark_ids)
    if expected_ids != actual_ids:
        missing = expected_ids - actual_ids
        extra = actual_ids - expected_ids
        print(f"  FAIL: Missing IDs: {missing}, Extra IDs: {extra}")
        return False

    print(f"  PASS: All {NUM_TEST_ROWS} messages received exactly once")
    return True


def cleanup() -> None:
    """Clean up test database."""
    print("\nCleaning up...")
    try:
        conn = s2.connect(host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD)
        cursor = conn.cursor()
        cursor.execute(f"DROP DATABASE IF EXISTS {DB_NAME}")
        conn.commit()
        cursor.close()
        conn.close()
        print("  Database cleaned up")
    except Exception as e:
        print(f"  Cleanup warning: {e}")


def main() -> int:
    print("=" * 60)
    print("Kafka-Row-Sender End-to-End Test")
    print("=" * 60)

    try:
        # Wait for services
        wait_for_services()

        # Setup
        setup_database()
        insert_test_data()

        # Run kafka-row-sender
        proc = run_kafka_row_sender(duration_seconds=10)

        # Give it time to process
        time.sleep(5)

        # Consume messages
        messages = consume_messages(timeout_seconds=10)

        # Stop kafka-row-sender
        print("\nStopping kafka-row-sender...")
        proc.send_signal(signal.SIGTERM)
        try:
            stdout, _ = proc.communicate(timeout=10)
            print("  kafka-row-sender output:")
            for line in stdout.strip().split("\n")[-10:]:  # Last 10 lines
                print(f"    {line}")
        except subprocess.TimeoutExpired:
            proc.kill()
            print("  WARNING: kafka-row-sender killed (didn't stop gracefully)")

        # Verify
        success = verify_results(messages)

        print("\n" + "=" * 60)
        if success:
            print("TEST PASSED")
            return 0
        else:
            print("TEST FAILED")
            return 1

    except Exception as e:
        print(f"\nERROR: {e}")
        import traceback

        traceback.print_exc()
        return 1

    finally:
        cleanup()


if __name__ == "__main__":
    sys.exit(main())
