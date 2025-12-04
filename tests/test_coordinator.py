"""Unit tests for coordinator.py - Coordinator class."""

import signal
from threading import Event
from unittest.mock import MagicMock, patch

import pytest

from kafka_row_sender.config import Settings
from kafka_row_sender.coordinator import Coordinator


class TestCoordinatorInit:
    """Tests for Coordinator initialization."""

    def test_init_stores_config(self, mock_settings: Settings) -> None:
        """Test that coordinator stores the config."""
        coordinator = Coordinator(mock_settings)
        assert coordinator._config is mock_settings

    def test_init_creates_stop_event(self, mock_settings: Settings) -> None:
        """Test that coordinator creates a stop event."""
        coordinator = Coordinator(mock_settings)
        assert isinstance(coordinator._stop_event, Event)
        assert not coordinator._stop_event.is_set()

    def test_init_workers_empty(self, mock_settings: Settings) -> None:
        """Test that workers list is initially empty."""
        coordinator = Coordinator(mock_settings)
        assert coordinator._workers == []

    def test_init_resources_none(self, mock_settings: Settings) -> None:
        """Test that resources are initially None."""
        coordinator = Coordinator(mock_settings)
        assert coordinator._db is None
        assert coordinator._producer is None


class TestCoordinatorSetupSignalHandlers:
    """Tests for Coordinator._setup_signal_handlers method."""

    def test_registers_sigterm_handler(self, mock_settings: Settings) -> None:
        """Test that SIGTERM handler is registered."""
        coordinator = Coordinator(mock_settings)

        with patch("signal.signal") as mock_signal:
            coordinator._setup_signal_handlers()

            # Verify SIGTERM and SIGINT handlers were registered
            calls = mock_signal.call_args_list
            sigterm_calls = [c for c in calls if c[0][0] == signal.SIGTERM]
            sigint_calls = [c for c in calls if c[0][0] == signal.SIGINT]

            assert len(sigterm_calls) == 1
            assert len(sigint_calls) == 1

    def test_signal_handler_sets_stop_event(self, mock_settings: Settings) -> None:
        """Test that signal handler sets the stop event."""
        coordinator = Coordinator(mock_settings)

        # Capture the handler that gets registered
        handler = None

        def capture_handler(sig: int, h: object) -> None:
            nonlocal handler
            if sig == signal.SIGTERM:
                handler = h

        with patch("signal.signal", side_effect=capture_handler):
            coordinator._setup_signal_handlers()

        assert handler is not None
        assert not coordinator._stop_event.is_set()

        # Call the handler
        handler(signal.SIGTERM, None)

        assert coordinator._stop_event.is_set()


class TestCoordinatorCreateResources:
    """Tests for Coordinator._create_resources method."""

    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_creates_database(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that database is created."""
        mock_db = MagicMock()
        mock_db_class.return_value = mock_db

        coordinator = Coordinator(mock_settings)
        coordinator._create_resources()

        mock_db_class.assert_called_once_with(mock_settings)
        assert coordinator._db is mock_db

    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_creates_producer(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that producer is created."""
        mock_producer = MagicMock()
        mock_producer_class.return_value = mock_producer

        coordinator = Coordinator(mock_settings)
        coordinator._create_resources()

        mock_producer_class.assert_called_once_with(mock_settings)
        assert coordinator._producer is mock_producer


class TestCoordinatorCreateWorkers:
    """Tests for Coordinator._create_workers method."""

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_creates_workers(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that workers are created."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        mock_outbox_worker = MagicMock()
        mock_sender_worker = MagicMock()
        mock_outbox_worker_class.return_value = mock_outbox_worker
        mock_sender_worker_class.return_value = mock_sender_worker

        coordinator = Coordinator(mock_settings)
        coordinator._create_resources()
        coordinator._create_workers()

        mock_outbox_worker_class.assert_called_once_with(
            mock_db, mock_settings, coordinator._stop_event
        )
        mock_sender_worker_class.assert_called_once_with(
            mock_db, mock_producer, mock_settings, coordinator._stop_event
        )
        assert len(coordinator._workers) == 2
        assert mock_outbox_worker in coordinator._workers
        assert mock_sender_worker in coordinator._workers

    def test_raises_when_resources_not_initialized(self, mock_settings: Settings) -> None:
        """Test that RuntimeError is raised when resources not initialized."""
        coordinator = Coordinator(mock_settings)

        with pytest.raises(RuntimeError, match="Resources not initialized"):
            coordinator._create_workers()


class TestCoordinatorRun:
    """Tests for Coordinator.run method."""

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_run_starts_workers(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that run starts all workers."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        mock_outbox_worker = MagicMock()
        mock_sender_worker = MagicMock()
        mock_outbox_worker_class.return_value = mock_outbox_worker
        mock_sender_worker_class.return_value = mock_sender_worker

        coordinator = Coordinator(mock_settings)

        # Set stop event immediately to avoid blocking
        coordinator._stop_event.set()

        with patch("signal.signal"):
            coordinator.run()

        mock_outbox_worker.start.assert_called_once()
        mock_sender_worker.start.assert_called_once()

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_run_waits_for_workers(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that run waits for workers to join."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        mock_outbox_worker = MagicMock()
        mock_sender_worker = MagicMock()
        mock_outbox_worker_class.return_value = mock_outbox_worker
        mock_sender_worker_class.return_value = mock_sender_worker

        coordinator = Coordinator(mock_settings)
        coordinator._stop_event.set()

        with patch("signal.signal"):
            coordinator.run()

        mock_outbox_worker.join.assert_called_once_with(timeout=30.0)
        mock_sender_worker.join.assert_called_once_with(timeout=30.0)

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_run_flushes_producer(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that run flushes and closes the producer."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        coordinator = Coordinator(mock_settings)
        coordinator._stop_event.set()

        with patch("signal.signal"):
            coordinator.run()

        mock_producer.flush.assert_called_with(timeout=10.0)
        mock_producer.close.assert_called_once()

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_run_logs_warning_on_remaining_messages(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that run logs warning when messages remain unflushed."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 5  # 5 messages remaining
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        coordinator = Coordinator(mock_settings)
        coordinator._stop_event.set()

        with (
            patch("signal.signal"),
            patch.object(coordinator._logger, "warning") as mock_warning,
        ):
            coordinator.run()

            # Should log warning about remaining messages
            warning_calls = [str(c) for c in mock_warning.call_args_list]
            assert any("5 messages" in c for c in warning_calls)

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_run_closes_producer_on_exception(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that producer is closed even on exception."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        mock_outbox_worker = MagicMock()
        mock_outbox_worker.start.side_effect = RuntimeError("Start failed")
        mock_outbox_worker_class.return_value = mock_outbox_worker

        coordinator = Coordinator(mock_settings)

        with patch("signal.signal"), pytest.raises(RuntimeError):
            coordinator.run()

        mock_producer.close.assert_called_once()

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_run_sets_up_signal_handlers(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that run sets up signal handlers."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        coordinator = Coordinator(mock_settings)
        coordinator._stop_event.set()

        with patch("signal.signal") as mock_signal:
            coordinator.run()

            # Should have registered SIGTERM and SIGINT handlers
            sigterm_calls = [c for c in mock_signal.call_args_list if c[0][0] == signal.SIGTERM]
            sigint_calls = [c for c in mock_signal.call_args_list if c[0][0] == signal.SIGINT]

            assert len(sigterm_calls) == 1
            assert len(sigint_calls) == 1

    @patch("kafka_row_sender.coordinator.KafkaRowSenderWorker")
    @patch("kafka_row_sender.coordinator.OutboxWriterWorker")
    @patch("kafka_row_sender.coordinator.KafkaProducerWrapper")
    @patch("kafka_row_sender.coordinator.Database")
    def test_run_logs_startup_message(
        self,
        mock_db_class: MagicMock,
        mock_producer_class: MagicMock,
        mock_outbox_worker_class: MagicMock,
        mock_sender_worker_class: MagicMock,
        mock_settings: Settings,
    ) -> None:
        """Test that run logs startup message with table and topic."""
        mock_db = MagicMock()
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_db_class.return_value = mock_db
        mock_producer_class.return_value = mock_producer

        coordinator = Coordinator(mock_settings)
        coordinator._stop_event.set()

        with (
            patch("signal.signal"),
            patch.object(coordinator._logger, "info") as mock_info,
        ):
            coordinator.run()

            # Should log startup with table and topic
            calls = [str(c) for c in mock_info.call_args_list]
            assert any(mock_settings.source_table in c for c in calls)
            assert any(mock_settings.kafka_topic in c for c in calls)
