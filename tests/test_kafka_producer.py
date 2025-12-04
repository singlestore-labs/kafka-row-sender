"""Unit tests for kafka_producer.py - KafkaProducerWrapper class."""

from unittest.mock import MagicMock, patch

import pytest

from kafka_row_sender.config import Settings
from kafka_row_sender.kafka_producer import KafkaProducerWrapper


class TestKafkaProducerWrapperInit:
    """Tests for KafkaProducerWrapper initialization."""

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_init_creates_producer_with_config(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test that initialization creates a producer with correct config."""
        mock_producer = MagicMock()
        mock_producer_class.return_value = mock_producer

        KafkaProducerWrapper(mock_settings)

        mock_producer_class.assert_called_once()
        config = mock_producer_class.call_args[0][0]
        assert config["bootstrap.servers"] == mock_settings.kafka_bootstrap_servers
        assert config["acks"] == mock_settings.kafka_acks
        assert config["enable.idempotence"] == mock_settings.kafka_enable_idempotence
        assert config["retries"] == 2147483647
        assert config["max.in.flight.requests.per.connection"] == 5
        assert config["linger.ms"] == 5
        assert config["batch.size"] == 16384

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_init_sets_closed_to_false(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test that _closed is initialized to False."""
        wrapper = KafkaProducerWrapper(mock_settings)
        assert wrapper._closed is False


class TestKafkaProducerWrapperSend:
    """Tests for KafkaProducerWrapper.send method."""

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_send_with_all_params(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test send with topic, value, key, and callback."""
        mock_producer = MagicMock()
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)

        callback = MagicMock()
        wrapper.send(
            topic="test_topic",
            value=b"test_value",
            key=b"test_key",
            on_delivery=callback,
        )

        mock_producer.produce.assert_called_once_with(
            topic="test_topic",
            value=b"test_value",
            key=b"test_key",
            callback=callback,
        )

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_send_without_key(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test send without key."""
        mock_producer = MagicMock()
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        wrapper.send(topic="test_topic", value=b"test_value")

        mock_producer.produce.assert_called_once_with(
            topic="test_topic",
            value=b"test_value",
            key=None,
            callback=None,
        )

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_send_without_callback(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test send without delivery callback."""
        mock_producer = MagicMock()
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        wrapper.send(topic="test_topic", value=b"test_value", key=b"key")

        mock_producer.produce.assert_called_once_with(
            topic="test_topic",
            value=b"test_value",
            key=b"key",
            callback=None,
        )


class TestKafkaProducerWrapperFlush:
    """Tests for KafkaProducerWrapper.flush method."""

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_flush_with_default_timeout(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test flush with default timeout."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        result = wrapper.flush()

        mock_producer.flush.assert_called_once_with(30.0)
        assert result == 0

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_flush_with_custom_timeout(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test flush with custom timeout."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        result = wrapper.flush(timeout=10.0)

        mock_producer.flush.assert_called_once_with(10.0)
        assert result == 0

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_flush_returns_remaining_count(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test flush returns number of messages still in queue."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 5
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        result = wrapper.flush()

        assert result == 5


class TestKafkaProducerWrapperPoll:
    """Tests for KafkaProducerWrapper.poll method."""

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_poll_with_default_timeout(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test poll with default timeout."""
        mock_producer = MagicMock()
        mock_producer.poll.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        result = wrapper.poll()

        mock_producer.poll.assert_called_once_with(0)
        assert result == 0

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_poll_with_custom_timeout(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test poll with custom timeout."""
        mock_producer = MagicMock()
        mock_producer.poll.return_value = 3
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        result = wrapper.poll(timeout=1.0)

        mock_producer.poll.assert_called_once_with(1.0)
        assert result == 3


class TestKafkaProducerWrapperClose:
    """Tests for KafkaProducerWrapper.close method."""

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_close_flushes_and_sets_closed(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test close flushes the producer and sets _closed."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        wrapper.close()

        mock_producer.flush.assert_called_once_with(30.0)
        assert wrapper._closed is True

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_close_with_custom_timeout(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test close with custom timeout."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        wrapper.close(timeout=5.0)

        mock_producer.flush.assert_called_once_with(5.0)

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_close_logs_warning_when_messages_remain(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test close logs warning when messages remain unflushed."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 5  # 5 messages unflushed
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)

        with patch.object(wrapper._logger, "warning") as mock_warning:
            wrapper.close()
            mock_warning.assert_called_once()
            assert "5 messages" in str(mock_warning.call_args)

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_close_is_idempotent(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test close can be called multiple times safely."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)
        wrapper.close()
        wrapper.close()  # Second call should be a no-op

        mock_producer.flush.assert_called_once()


class TestKafkaProducerWrapperContextManager:
    """Tests for KafkaProducerWrapper context manager."""

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_context_manager_enter_returns_self(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test __enter__ returns the wrapper instance."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)

        with wrapper as ctx:
            assert ctx is wrapper

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_context_manager_exit_closes_producer(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test __exit__ closes the producer."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)

        with wrapper:
            pass

        mock_producer.flush.assert_called_once()
        assert wrapper._closed is True

    @patch("kafka_row_sender.kafka_producer.Producer")
    def test_context_manager_closes_on_exception(
        self, mock_producer_class: MagicMock, mock_settings: Settings
    ) -> None:
        """Test producer is closed even when exception occurs."""
        mock_producer = MagicMock()
        mock_producer.flush.return_value = 0
        mock_producer_class.return_value = mock_producer

        wrapper = KafkaProducerWrapper(mock_settings)

        with pytest.raises(RuntimeError), wrapper:
            raise RuntimeError("test error")

        mock_producer.flush.assert_called_once()
        assert wrapper._closed is True
