"""Unit tests for workers/outbox_writer.py - OutboxWriterWorker class."""

from threading import Event
from typing import Any
from unittest.mock import MagicMock, patch

from kafka_row_sender.config import Settings
from kafka_row_sender.workers.outbox_writer import OutboxWriterWorker


class TestOutboxWriterWorkerInit:
    """Tests for OutboxWriterWorker initialization."""

    def test_init_stores_db(
        self, mock_db: MagicMock, mock_settings: Settings, stop_event: Event
    ) -> None:
        """Test that worker stores the database instance."""
        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        assert worker._db is mock_db

    def test_init_stores_config(
        self, mock_db: MagicMock, mock_settings: Settings, stop_event: Event
    ) -> None:
        """Test that worker stores the config."""
        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        assert worker._config is mock_settings

    def test_init_sets_name(
        self, mock_db: MagicMock, mock_settings: Settings, stop_event: Event
    ) -> None:
        """Test that worker has correct name."""
        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        assert worker._name == "outbox_writer"


class TestOutboxWriterWorkerPollInterval:
    """Tests for OutboxWriterWorker._get_poll_interval method."""

    def test_returns_config_value(
        self, mock_db: MagicMock, mock_settings: Settings, stop_event: Event
    ) -> None:
        """Test that poll interval is from config."""
        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        assert worker._get_poll_interval() == mock_settings.outbox_writer_poll_interval


class TestOutboxWriterWorkerRunIteration:
    """Tests for OutboxWriterWorker._run_iteration method."""

    def test_does_nothing_when_no_new_rows(
        self, mock_db: MagicMock, mock_settings: Settings, stop_event: Event
    ) -> None:
        """Test that nothing happens when there are no new rows."""
        mock_db.get_current_watermark.return_value = 100
        mock_db.fetch_new_rows.return_value = []

        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        worker._run_iteration()

        mock_db.get_current_watermark.assert_called_once_with(mock_settings.source_table)
        mock_db.fetch_new_rows.assert_called_once()
        mock_db.transaction.assert_not_called()

    def test_processes_new_rows(
        self,
        mock_db: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
        sample_rows: list[dict[str, Any]],
    ) -> None:
        """Test that new rows are processed correctly."""
        # Set up the watermark column correctly
        mock_settings_copy = Settings(
            db_user="test_user",
            db_password="test_password",
            db_name="test_db",
            source_table="test_source",
            kafka_topic="test_topic",
            source_watermark_column="id",  # matches sample_rows
            kafka_key_column="user_id",
        )

        mock_db.get_current_watermark.return_value = 0
        mock_db.fetch_new_rows.return_value = sample_rows
        mock_db._config = mock_settings_copy

        # Set up transaction context manager
        mock_cursor = MagicMock()
        mock_db.transaction.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.transaction.return_value.__exit__ = MagicMock(return_value=False)

        worker = OutboxWriterWorker(mock_db, mock_settings_copy, stop_event)
        worker._run_iteration()

        # Verify watermark was fetched
        mock_db.get_current_watermark.assert_called_once_with("test_source")

        # Verify new rows were fetched
        mock_db.fetch_new_rows.assert_called_once_with(
            source_table="test_source",
            watermark_column="id",
            last_watermark=0,
            batch_size=1000,  # default from Settings
            columns=None,
        )

        # Verify transaction was used
        mock_db.transaction.assert_called_once()

        # Verify outbox batch was inserted
        mock_db.insert_outbox_batch.assert_called_once()
        call_args = mock_db.insert_outbox_batch.call_args
        assert call_args.kwargs["cursor"] is mock_cursor
        assert call_args.kwargs["rows"] == sample_rows
        assert call_args.kwargs["source_table"] == "test_source"
        assert call_args.kwargs["kafka_topic"] == "test_topic"

        # Verify watermark was updated
        mock_db.update_watermark.assert_called_once()
        watermark_call = mock_db.update_watermark.call_args
        assert watermark_call.kwargs["cursor"] is mock_cursor
        assert watermark_call.kwargs["source_table"] == "test_source"
        assert watermark_call.kwargs["new_watermark"] == 3  # max id from sample_rows

    def test_calculates_max_watermark_correctly(
        self, mock_db: MagicMock, stop_event: Event
    ) -> None:
        """Test that max watermark is calculated from fetched rows."""
        mock_settings = Settings(
            db_user="test_user",
            db_password="test_password",
            db_name="test_db",
            source_table="test_source",
            kafka_topic="test_topic",
            source_watermark_column="watermark_id",
        )

        rows = [
            {"watermark_id": 10, "data": "a"},
            {"watermark_id": 5, "data": "b"},
            {"watermark_id": 25, "data": "c"},  # max
            {"watermark_id": 15, "data": "d"},
        ]

        mock_db.get_current_watermark.return_value = 0
        mock_db.fetch_new_rows.return_value = rows
        mock_db._config = mock_settings

        mock_cursor = MagicMock()
        mock_db.transaction.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.transaction.return_value.__exit__ = MagicMock(return_value=False)

        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        worker._run_iteration()

        # Verify max watermark (25) was used
        watermark_call = mock_db.update_watermark.call_args
        assert watermark_call.kwargs["new_watermark"] == 25

    def test_uses_source_columns_list(self, mock_db: MagicMock, stop_event: Event) -> None:
        """Test that source columns list is passed to fetch."""
        mock_settings = Settings(
            db_user="test_user",
            db_password="test_password",
            db_name="test_db",
            source_table="test_source",
            kafka_topic="test_topic",
            source_watermark_column="id",
            source_columns="id,name,email",
        )

        mock_db.get_current_watermark.return_value = 0
        mock_db.fetch_new_rows.return_value = []
        mock_db._config = mock_settings

        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        worker._run_iteration()

        # Verify columns list was passed
        call_args = mock_db.fetch_new_rows.call_args
        assert call_args.kwargs["columns"] == ["id", "name", "email"]

    def test_uses_kafka_key_column(self, mock_db: MagicMock, stop_event: Event) -> None:
        """Test that kafka key column is passed to insert."""
        mock_settings = Settings(
            db_user="test_user",
            db_password="test_password",
            db_name="test_db",
            source_table="test_source",
            kafka_topic="test_topic",
            source_watermark_column="id",
            kafka_key_column="user_id",
        )

        rows = [{"id": 1, "user_id": "u1", "data": "test"}]
        mock_db.get_current_watermark.return_value = 0
        mock_db.fetch_new_rows.return_value = rows
        mock_db._config = mock_settings

        mock_cursor = MagicMock()
        mock_db.transaction.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.transaction.return_value.__exit__ = MagicMock(return_value=False)

        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        worker._run_iteration()

        # Verify key column was passed
        call_args = mock_db.insert_outbox_batch.call_args
        assert call_args.kwargs["key_column"] == "user_id"

    def test_logs_progress(
        self,
        mock_db: MagicMock,
        mock_settings: Settings,
        stop_event: Event,
    ) -> None:
        """Test that progress is logged."""
        mock_settings_copy = Settings(
            db_user="test_user",
            db_password="test_password",
            db_name="test_db",
            source_table="test_source",
            kafka_topic="test_topic",
            source_watermark_column="id",
        )

        rows = [{"id": 5, "data": "test"}]
        mock_db.get_current_watermark.return_value = 0
        mock_db.fetch_new_rows.return_value = rows
        mock_db._config = mock_settings_copy

        mock_cursor = MagicMock()
        mock_db.transaction.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_db.transaction.return_value.__exit__ = MagicMock(return_value=False)

        worker = OutboxWriterWorker(mock_db, mock_settings_copy, stop_event)

        with patch.object(worker._logger, "info") as mock_info:
            worker._run_iteration()

            mock_info.assert_called_once()
            log_message = str(mock_info.call_args)
            assert "1 rows" in log_message
            assert "0" in log_message  # old watermark
            assert "5" in log_message  # new watermark


class TestOutboxWriterWorkerIntegration:
    """Integration-style tests for OutboxWriterWorker."""

    def test_worker_lifecycle(
        self, mock_db: MagicMock, mock_settings: Settings, stop_event: Event
    ) -> None:
        """Test worker can be started and stopped."""
        mock_db.get_current_watermark.return_value = 0
        mock_db.fetch_new_rows.return_value = []

        worker = OutboxWriterWorker(mock_db, mock_settings, stop_event)
        worker.start()

        # Let it run briefly
        import time

        time.sleep(0.05)

        # Stop and wait
        stop_event.set()
        worker.join(timeout=1.0)

        # Verify it called the DB at least once
        assert mock_db.get_current_watermark.called
