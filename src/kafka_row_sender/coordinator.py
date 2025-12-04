"""Coordinator for managing worker lifecycle and graceful shutdown."""

import logging
import signal
from threading import Event
from typing import TYPE_CHECKING

from kafka_row_sender.config import Settings
from kafka_row_sender.db import Database
from kafka_row_sender.kafka_producer import KafkaProducerWrapper
from kafka_row_sender.workers.kafka_row_sender import KafkaRowSenderWorker
from kafka_row_sender.workers.outbox_writer import OutboxWriterWorker

if TYPE_CHECKING:
    from kafka_row_sender.workers.base import BaseWorker


class Coordinator:
    """
    Manages worker lifecycle and graceful shutdown.

    Coordinates the outbox writer and Kafka sender workers, handling signal-based
    shutdown and resource cleanup.

    Parameters
    ----------
    config : Settings
        Application settings.

    Attributes
    ----------
    _config : Settings
        The configuration settings.
    _stop_event : Event
        Threading event used to signal workers to stop.
    _workers : list of BaseWorker
        List of worker instances.
    _logger : logging.Logger
        Logger instance for this class.
    _db : Database or None
        Shared database connection.
    _producer : KafkaProducerWrapper or None
        Shared Kafka producer.
    """

    def __init__(self, config: Settings):
        self._config = config
        self._stop_event = Event()
        self._workers: list[BaseWorker] = []
        self._logger = logging.getLogger(__name__)

        # Shared resources
        self._db: Database | None = None
        self._producer: KafkaProducerWrapper | None = None

    def _setup_signal_handlers(self) -> None:
        """
        Register handlers for graceful shutdown.

        Sets up SIGTERM and SIGINT handlers to trigger the stop event.
        """

        def handler(signum: int, frame: object) -> None:
            self._logger.info(f"Received signal {signum}, initiating shutdown")
            self._stop_event.set()

        signal.signal(signal.SIGTERM, handler)
        signal.signal(signal.SIGINT, handler)

    def _create_resources(self) -> None:
        """
        Create shared database and Kafka resources.

        Initializes the database connection and Kafka producer that will be
        shared across workers.

        Raises
        ------
        RuntimeError
            If required database tables do not exist.
        """
        self._db = Database(self._config)
        self._db.validate_tables_exist()
        self._producer = KafkaProducerWrapper(self._config)

    def _create_workers(self) -> None:
        """
        Instantiate all workers.

        Creates the outbox writer and Kafka sender workers.

        Raises
        ------
        RuntimeError
            If resources have not been initialized.
        """
        if not self._db or not self._producer:
            raise RuntimeError("Resources not initialized")

        self._workers = [
            OutboxWriterWorker(self._db, self._config, self._stop_event),
            KafkaRowSenderWorker(self._db, self._producer, self._config, self._stop_event),
        ]

    def run(self) -> None:
        """
        Start workers and wait for shutdown.

        Main entry point that initializes resources, starts all workers,
        and handles graceful shutdown when a stop signal is received.
        """
        self._setup_signal_handlers()
        self._create_resources()
        self._create_workers()

        source = self._config.source_table
        topic = self._config.kafka_topic
        self._logger.info(f"Starting kafka-row-sender for table: {source} -> {topic}")

        try:
            # Start all workers
            for worker in self._workers:
                worker.start()

            # Wait for stop signal
            self._stop_event.wait()

            # Graceful shutdown
            self._logger.info("Shutting down workers...")
            for worker in self._workers:
                worker.join(timeout=30.0)
        finally:
            # Final flush and close of Kafka producer
            if self._producer:
                remaining = self._producer.flush(timeout=10.0)
                if remaining > 0:
                    self._logger.warning(f"{remaining} messages not flushed during shutdown")
                self._producer.close()

            self._logger.info("Shutdown complete")
