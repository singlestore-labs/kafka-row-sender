"""Pytest fixtures and configuration for kafka-row-sender tests."""

from threading import Event
from typing import Any
from unittest.mock import MagicMock

import pytest

from kafka_row_sender.config import InitSettings, Settings


@pytest.fixture
def mock_init_settings() -> InitSettings:
    """Create an InitSettings instance with test values."""
    return InitSettings(
        db_host="localhost",
        db_port=3306,
        db_user="test_user",
        db_password="test_password",
        db_name="test_db",
        db_connect_timeout=10,
        watermark_table="test_watermark",
        outbox_table="test_outbox",
    )


@pytest.fixture
def mock_settings() -> Settings:
    """Create a Settings instance with test values."""
    return Settings(
        db_host="localhost",
        db_port=3306,
        db_user="test_user",
        db_password="test_password",
        db_name="test_db",
        source_table="test_source",
        kafka_topic="test_topic",
        kafka_bootstrap_servers="localhost:9092",
        watermark_table="test_watermark",
        outbox_table="test_outbox",
        source_watermark_column="id",
        kafka_key_column="user_id",
        outbox_writer_poll_interval=0.1,
        kafka_sender_poll_interval=0.1,
        outbox_writer_batch_size=100,
        kafka_sender_batch_size=50,
    )


@pytest.fixture
def stop_event() -> Event:
    """Create a threading Event for worker tests."""
    return Event()


@pytest.fixture
def mock_connection() -> MagicMock:
    """Create a mock database connection."""
    conn = MagicMock()
    cursor = MagicMock()
    conn.cursor.return_value = cursor
    cursor.__enter__ = MagicMock(return_value=cursor)
    cursor.__exit__ = MagicMock(return_value=False)
    return conn


@pytest.fixture
def mock_cursor() -> MagicMock:
    """Create a mock database cursor."""
    cursor = MagicMock()
    cursor.description = [("col1",), ("col2",)]
    cursor.fetchall.return_value = []
    cursor.fetchone.return_value = None
    return cursor


@pytest.fixture
def mock_db(mock_settings: Settings) -> MagicMock:
    """Create a mock Database instance."""
    db = MagicMock()
    db._config = mock_settings
    return db


@pytest.fixture
def mock_producer() -> MagicMock:
    """Create a mock KafkaProducerWrapper instance."""
    producer = MagicMock()
    producer.send = MagicMock()
    producer.flush = MagicMock(return_value=0)
    producer.poll = MagicMock(return_value=0)
    producer.close = MagicMock()
    return producer


@pytest.fixture
def sample_rows() -> list[dict[str, Any]]:
    """Create sample database rows for testing."""
    return [
        {"id": 1, "user_id": "user1", "data": "test1"},
        {"id": 2, "user_id": "user2", "data": "test2"},
        {"id": 3, "user_id": "user3", "data": "test3"},
    ]


@pytest.fixture
def sample_outbox_entries() -> list[dict[str, Any]]:
    """Create sample outbox entries for testing."""
    return [
        {
            "source_table": "test_source",
            "source_watermark_id": 1,
            "kafka_topic": "test_topic",
            "kafka_key": "key1",
            "payload": '{"id": 1, "data": "test1"}',
            "retry_count": 0,
        },
        {
            "source_table": "test_source",
            "source_watermark_id": 2,
            "kafka_topic": "test_topic",
            "kafka_key": "key2",
            "payload": '{"id": 2, "data": "test2"}',
            "retry_count": 0,
        },
    ]
