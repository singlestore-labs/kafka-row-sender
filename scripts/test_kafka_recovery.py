#!/usr/bin/env python3
"""Test Kafka failure recovery.

This script:
1. Sets up database and inserts rows
2. Stops Kafka
3. Starts kafka-row-sender (it should fail to send and backoff)
4. Restarts Kafka
5. Verifies messages are eventually delivered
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
DB_NAME = "test_kafka_recovery"
KAFKA_BOOTSTRAP = "localhost:9092"
KAFKA_TOPIC = "test-recovery"
NUM_TEST_ROWS = 5


def run_cmd(cmd: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    """Run a shell command."""
    result = subprocess.run(cmd, shell=True, capture_output=True, text=True)
    if check and result.returncode != 0:
        print(f"Command failed: {cmd}")
        print(f"stderr: {result.stderr}")
    return result


def setup_database() -> None:
    """Create test database and tables."""
    print("Setting up database...")
    conn = s2.connect(host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD)
    cursor = conn.cursor()

    cursor.execute(f"DROP DATABASE IF EXISTS {DB_NAME}")
    cursor.execute(f"CREATE DATABASE {DB_NAME}")
    cursor.execute(f"USE {DB_NAME}")

    cursor.execute("""
        CREATE TABLE orders (
            WatermarkId BIGINT AUTO_INCREMENT PRIMARY KEY,
            customer_id INT NOT NULL,
            amount DECIMAL(10,2) NOT NULL
        )
    """)

    cursor.execute("""
        CREATE ROWSTORE TABLE kafka_row_sender_watermark (
            source_table VARCHAR(255) NOT NULL PRIMARY KEY,
            last_watermark_id BIGINT NOT NULL DEFAULT 0,
            updated_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
        )
    """)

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

    # Insert test data
    for i in range(NUM_TEST_ROWS):
        cursor.execute(
            "INSERT INTO orders (customer_id, amount) VALUES (%s, %s)",
            (100 + i, 10.00 + i),
        )

    conn.commit()
    cursor.close()
    conn.close()
    print(f"  Created database with {NUM_TEST_ROWS} orders")


def get_kafka_row_sender_env() -> dict[str, str]:
    """Get environment for kafka-row-sender."""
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
            "KAFKA_ROW_SENDER_OUTBOX_WRITER_POLL_INTERVAL": "0.5",
            "KAFKA_ROW_SENDER_KAFKA_SENDER_POLL_INTERVAL": "0.5",
            "KAFKA_ROW_SENDER_KAFKA_RETRY_BACKOFF_BASE": "1.0",
            "KAFKA_ROW_SENDER_KAFKA_RETRY_BACKOFF_MAX": "5.0",
        }
    )
    return env


def consume_messages(timeout_seconds: int) -> list[dict[str, Any]]:
    """Consume messages from Kafka topic."""
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": "test-recovery-consumer",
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
            continue

        try:
            value = json.loads(msg.value().decode("utf-8"))
            messages.append(value)
        except Exception:
            pass

        if len(messages) >= NUM_TEST_ROWS:
            break

    consumer.close()
    return messages


def cleanup() -> None:
    """Clean up test database."""
    try:
        conn = s2.connect(host=DB_HOST, port=DB_PORT, user=DB_USER, password=DB_PASSWORD)
        cursor = conn.cursor()
        cursor.execute(f"DROP DATABASE IF EXISTS {DB_NAME}")
        conn.commit()
        cursor.close()
        conn.close()
    except Exception:
        pass


def main() -> int:
    print("=" * 60)
    print("Kafka Failure Recovery Test")
    print("=" * 60)

    try:
        # 1. Setup
        setup_database()

        # 2. Stop Kafka
        print("\nStopping Kafka...")
        run_cmd("docker compose stop kafka", check=False)
        time.sleep(2)
        print("  Kafka stopped")

        # 3. Start kafka-row-sender (it will fail to connect)
        print("\nStarting kafka-row-sender (Kafka is down, expect failures)...")
        proc = subprocess.Popen(
            ["uv", "run", "kafka-row-sender"],
            env=get_kafka_row_sender_env(),
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )

        # Let it run and fail for a few seconds
        time.sleep(5)
        print("  kafka-row-sender running (should be retrying)")

        # 4. Restart Kafka
        print("\nRestarting Kafka...")
        run_cmd("docker compose start kafka")

        # Wait for Kafka to be healthy
        for _ in range(30):
            result = run_cmd("docker compose ps kafka | grep healthy", check=False)
            if result.returncode == 0:
                break
            time.sleep(1)
        print("  Kafka restarted and healthy")

        # 5. Wait for messages to be delivered
        print("\nWaiting for messages to be delivered...")
        time.sleep(10)

        # 6. Stop kafka-row-sender
        print("\nStopping kafka-row-sender...")
        proc.send_signal(signal.SIGTERM)
        try:
            stdout, _ = proc.communicate(timeout=15)
            # Show relevant log lines
            lines = stdout.strip().split("\n")
            print("  Last log lines:")
            for line in lines[-15:]:
                print(f"    {line}")
        except subprocess.TimeoutExpired:
            proc.kill()

        # 7. Consume and verify
        print("\nConsuming messages...")
        messages = consume_messages(timeout_seconds=10)
        print(f"  Received {len(messages)} messages")

        # Verify
        if len(messages) == NUM_TEST_ROWS:
            watermark_ids = sorted([m["WatermarkId"] for m in messages])
            expected = list(range(1, NUM_TEST_ROWS + 1))
            if watermark_ids == expected:
                print("\n" + "=" * 60)
                print("TEST PASSED - Kafka failure recovery works!")
                print("  Messages were queued during outage and delivered after recovery")
                print("=" * 60)
                return 0
            else:
                print(f"\nFAIL: Wrong watermark IDs. Expected {expected}, got {watermark_ids}")
                return 1
        else:
            print(f"\nFAIL: Expected {NUM_TEST_ROWS} messages, got {len(messages)}")
            return 1

    except Exception as e:
        print(f"\nERROR: {e}")
        import traceback

        traceback.print_exc()
        return 1

    finally:
        cleanup()
        # Make sure Kafka is running for other tests
        run_cmd("docker compose start kafka", check=False)


if __name__ == "__main__":
    sys.exit(main())
