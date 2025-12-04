"""Unit tests for workers/kafka_row_sender.py - KafkaRowSenderWorker class."""

import time
from threading import Event
from typing import Any
from unittest.mock import MagicMock, patch

from kafka_row_sender.config import Settings
from kafka_row_sender.workers.kafka_row_sender import KafkaRowSenderWorker


class TestKafkaRowSenderWorkerInit:
    """Tests for KafkaRowSenderWorker initialization."""

    def test_init_stores_db(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that worker stores the database instance."""
        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        assert worker._db is mock_db

    def test_init_stores_producer(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that worker stores the producer instance."""
        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        assert worker._producer is mock_producer

    def test_init_stores_config(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that worker stores the config."""
        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        assert worker._config is mock_settings

    def test_init_sets_name(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that worker has correct name."""
        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        assert worker._name == "kafka_row_sender"

    def test_init_sets_backoff(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that worker initializes backoff from config."""
        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        assert worker._backoff == mock_settings.kafka_retry_backoff_base


class TestKafkaRowSenderWorkerPollInterval:
    """Tests for KafkaRowSenderWorker._get_poll_interval method."""

    def test_returns_config_value(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that poll interval is from config."""
        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        assert worker._get_poll_interval() == mock_settings.kafka_sender_poll_interval


class TestKafkaRowSenderWorkerGetEntryKey:
    """Tests for KafkaRowSenderWorker._get_entry_key method."""

    def test_returns_tuple(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that entry key is a tuple of (source_table, source_watermark_id)."""
        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        entry = {
            "source_table": "test_table",
            "source_watermark_id": 123,
            "kafka_topic": "topic",
            "kafka_key": "key",
            "payload": "{}",
            "retry_count": 0,
        }
        result = worker._get_entry_key(entry)
        assert result == ("test_table", 123)
        assert isinstance(result, tuple)


class TestKafkaRowSenderWorkerRunIteration:
    """Tests for KafkaRowSenderWorker._run_iteration method."""

    def test_does_nothing_when_no_entries(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that nothing happens when outbox is empty."""
        mock_db.fetch_outbox_batch.return_value = []

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

        mock_db.fetch_outbox_batch.assert_called_once_with(
            mock_settings.kafka_sender_batch_size,
            mock_settings.source_table,
        )
        mock_producer.send.assert_not_called()

    def test_sends_messages_to_kafka(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
        sample_outbox_entries: list[dict[str, Any]],
    ) -> None:
        """Test that outbox entries are sent to Kafka."""
        mock_db.fetch_outbox_batch.return_value = sample_outbox_entries

        # Simulate successful delivery
        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            if on_delivery:
                on_delivery(None, MagicMock())  # No error

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

        # Verify send was called for each entry
        assert mock_producer.send.call_count == 2

    def test_handles_string_payload(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test handling of string payload."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": '{"data": "test"}',
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            assert isinstance(value, bytes)
            if on_delivery:
                on_delivery(None, MagicMock())

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

        mock_producer.send.assert_called_once()

    def test_handles_bytes_payload(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test handling of bytes payload."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": b'{"data": "test"}',
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            assert value == b'{"data": "test"}'
            if on_delivery:
                on_delivery(None, MagicMock())

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

    def test_handles_dict_payload(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test handling of dict payload (from JSON column)."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": {"data": "test"},  # dict from JSON column
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            assert b'"data"' in value
            if on_delivery:
                on_delivery(None, MagicMock())

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

    def test_encodes_kafka_key(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that kafka key is encoded to bytes."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": "my_key",
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            assert key == b"my_key"
            if on_delivery:
                on_delivery(None, MagicMock())

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

    def test_none_kafka_key_stays_none(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that None kafka key stays None."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            assert key is None
            if on_delivery:
                on_delivery(None, MagicMock())

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

    def test_deletes_successful_entries(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
        sample_outbox_entries: list[dict[str, Any]],
    ) -> None:
        """Test that successfully sent entries are deleted."""
        mock_db.fetch_outbox_batch.return_value = sample_outbox_entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            if on_delivery:
                on_delivery(None, MagicMock())

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

        # Verify entries were deleted
        mock_db.delete_outbox_entries.assert_called_once()
        deleted_keys = mock_db.delete_outbox_entries.call_args[0][0]
        assert ("test_source", 1) in deleted_keys
        assert ("test_source", 2) in deleted_keys

    def test_updates_error_for_failed_entries(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that failed entries have their error updated."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            if on_delivery:
                on_delivery("Connection refused", None)  # Error

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)

        with patch("kafka_row_sender.workers.kafka_row_sender.time.sleep"):
            worker._run_iteration()

        mock_db.update_outbox_error.assert_called_once_with("test", 1, "Connection refused")

    def test_skips_entries_exceeding_max_retries(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that entries exceeding max retries are skipped and deleted."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 200,  # Exceeds max retries (100)
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._run_iteration()

        # Should not send to Kafka
        mock_producer.send.assert_not_called()

        # Should delete the entry
        mock_db.delete_outbox_entries.assert_called_once()
        deleted_keys = mock_db.delete_outbox_entries.call_args[0][0]
        assert ("test", 1) in deleted_keys

    def test_resets_backoff_on_success(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
        sample_outbox_entries: list[dict[str, Any]],
    ) -> None:
        """Test that backoff is reset after successful send."""
        mock_db.fetch_outbox_batch.return_value = sample_outbox_entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            if on_delivery:
                on_delivery(None, MagicMock())

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._backoff = 30.0  # Simulate previous backoff increase

        worker._run_iteration()

        assert worker._backoff == mock_settings.kafka_retry_backoff_base

    def test_increases_backoff_on_failure(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that backoff increases after failed send."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            if on_delivery:
                on_delivery("Error", None)

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        initial_backoff = worker._backoff

        with patch("kafka_row_sender.workers.kafka_row_sender.time.sleep"):
            worker._run_iteration()

        assert worker._backoff == initial_backoff * 2

    def test_backoff_capped_at_max(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that backoff is capped at max value."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries

        def mock_send(topic: str, value: bytes, key: bytes | None, on_delivery: Any) -> None:
            if on_delivery:
                on_delivery("Error", None)

        mock_producer.send.side_effect = mock_send
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker._backoff = mock_settings.kafka_retry_backoff_max  # Already at max

        with patch("kafka_row_sender.workers.kafka_row_sender.time.sleep"):
            worker._run_iteration()

        # Should stay at max
        assert worker._backoff == mock_settings.kafka_retry_backoff_max

    def test_handles_flush_timeout(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test handling of flush timeout (remaining messages)."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries
        mock_producer.flush.return_value = 1  # 1 message not delivered

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)

        with patch("kafka_row_sender.workers.kafka_row_sender.time.sleep"):
            worker._run_iteration()

        # Should update error for the undelivered entry
        mock_db.update_outbox_error.assert_called_once()
        assert "Flush timeout" in str(mock_db.update_outbox_error.call_args)

    def test_handles_flush_exception(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test handling of flush exception."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries
        mock_producer.flush.side_effect = RuntimeError("Flush failed")

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)

        with patch("kafka_row_sender.workers.kafka_row_sender.time.sleep"):
            worker._run_iteration()

        # Should update error for entries
        mock_db.update_outbox_error.assert_called()

    def test_handles_send_exception(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test handling of send exception."""
        entries = [
            {
                "source_table": "test",
                "source_watermark_id": 1,
                "kafka_topic": "topic",
                "kafka_key": None,
                "payload": "{}",
                "retry_count": 0,
            }
        ]
        mock_db.fetch_outbox_batch.return_value = entries
        mock_producer.send.side_effect = RuntimeError("Send failed")
        mock_producer.flush.return_value = 0

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)

        with patch("kafka_row_sender.workers.kafka_row_sender.time.sleep"):
            worker._run_iteration()

        # Should update error
        mock_db.update_outbox_error.assert_called_once()
        assert "Send failed" in str(mock_db.update_outbox_error.call_args)


class TestKafkaRowSenderWorkerIntegration:
    """Integration-style tests for KafkaRowSenderWorker."""

    def test_worker_lifecycle(
        self,
        mock_db: MagicMock,
        mock_producer: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test worker can be started and stopped."""
        mock_db.fetch_outbox_batch.return_value = []

        worker = KafkaRowSenderWorker(mock_db, mock_producer, mock_settings, stop_event)
        worker.start()

        # Let it run briefly
        time.sleep(0.05)

        # Stop and wait
        stop_event.set()
        worker.join(timeout=1.0)

        # Verify it called the DB at least once
        assert mock_db.fetch_outbox_batch.called
