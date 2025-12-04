"""Kafka producer wrapper with idempotence support."""

import logging
from collections.abc import Callable
from types import TracebackType
from typing import Any, cast

from confluent_kafka import Producer

from kafka_row_sender.config import Settings


class KafkaProducerWrapper:
    """
    Wrapper around confluent_kafka.Producer with idempotent configuration.

    Provides a simplified interface for sending messages to Kafka with
    idempotent producer settings for exactly-once semantics.

    Parameters
    ----------
    config : Settings
        Application settings containing Kafka connection parameters.

    Attributes
    ----------
    _logger : logging.Logger
        Logger instance for this class.
    _producer : Producer
        The underlying confluent_kafka Producer.
    _closed : bool
        Whether the producer has been closed.
    """

    def __init__(self, config: Settings):
        self._logger = logging.getLogger(__name__)
        self._producer = Producer(
            {
                "bootstrap.servers": config.kafka_bootstrap_servers,
                "acks": config.kafka_acks,
                "enable.idempotence": config.kafka_enable_idempotence,
                "retries": 2147483647,  # Max int, retry forever
                "max.in.flight.requests.per.connection": 5,  # Required for idempotence
                "linger.ms": 5,  # Small batching for latency
                "batch.size": 16384,
            }
        )
        self._closed = False

    def send(
        self,
        topic: str,
        value: bytes,
        key: bytes | None = None,
        on_delivery: Callable[[Any, Any], None] | None = None,
    ) -> None:
        """
        Send a message to Kafka.

        Parameters
        ----------
        topic : str
            The Kafka topic to send to.
        value : bytes
            The message payload.
        key : bytes or None, optional
            The message key for partitioning.
        on_delivery : callable or None, optional
            Callback function called when delivery is confirmed or fails.
            Signature: (error, message) -> None.
        """
        self._producer.produce(
            topic=topic,
            value=value,
            key=key,
            callback=on_delivery,
        )

    def flush(self, timeout: float = 30.0) -> int:
        """
        Flush pending messages.

        Parameters
        ----------
        timeout : float, optional
            Maximum time to wait in seconds (default is 30.0).

        Returns
        -------
        int
            Number of messages still in queue after flush.
        """
        return cast("int", self._producer.flush(timeout))

    def poll(self, timeout: float = 0) -> int:
        """
        Poll for delivery callbacks.

        Parameters
        ----------
        timeout : float, optional
            Maximum time to wait in seconds (default is 0).

        Returns
        -------
        int
            Number of events processed.
        """
        return cast("int", self._producer.poll(timeout))

    def close(self, timeout: float = 30.0) -> None:
        """
        Close the producer and release resources.

        Parameters
        ----------
        timeout : float, optional
            Maximum time to wait for pending messages to flush (default is 30.0).
        """
        if self._closed:
            return
        remaining = self._producer.flush(timeout)
        if remaining > 0:
            self._logger.warning(f"{remaining} messages not flushed during close")
        self._closed = True

    def __enter__(self) -> "KafkaProducerWrapper":
        """
        Enter context manager.

        Returns
        -------
        KafkaProducerWrapper
            This producer instance.
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """
        Exit context manager and close producer.

        Parameters
        ----------
        exc_type : type of BaseException or None
            The exception type if an exception was raised.
        exc_val : BaseException or None
            The exception instance if an exception was raised.
        exc_tb : TracebackType or None
            The traceback if an exception was raised.
        """
        self.close()
