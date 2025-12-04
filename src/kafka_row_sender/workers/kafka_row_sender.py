"""Kafka row sender worker - reads from outbox and sends to Kafka."""

import json
import time
from collections.abc import Callable
from threading import Event, Lock
from typing import Any

from kafka_row_sender.config import Settings
from kafka_row_sender.db import Database
from kafka_row_sender.kafka_producer import KafkaProducerWrapper
from kafka_row_sender.workers.base import BaseWorker

#: Type alias for outbox entry key: (source_table, source_watermark_id)
EntryKey = tuple[str, int]


class KafkaRowSenderWorker(BaseWorker):
    """
    Read from outbox and send to Kafka.

    This worker reads entries from the outbox table, sends them to Kafka,
    deletes successfully sent entries, and retries failed entries with
    exponential backoff.

    Parameters
    ----------
    db : Database
        Database connection for reading and writing.
    producer : KafkaProducerWrapper
        Kafka producer for sending messages.
    config : Settings
        Application settings.
    stop_event : Event
        Threading event to signal the worker to stop.

    Attributes
    ----------
    _db : Database
        Database connection instance.
    _producer : KafkaProducerWrapper
        Kafka producer instance.
    _config : Settings
        Configuration settings.
    _backoff : float
        Current backoff time in seconds for retries.
    """

    def __init__(
        self,
        db: Database,
        producer: KafkaProducerWrapper,
        config: Settings,
        stop_event: Event,
    ):
        super().__init__("kafka_row_sender", stop_event)
        self._db = db
        self._producer = producer
        self._config = config
        self._backoff = config.kafka_retry_backoff_base

    def _get_poll_interval(self) -> float:
        """
        Return the poll interval for this worker.

        Returns
        -------
        float
            The configured poll interval in seconds.
        """
        return self._config.kafka_sender_poll_interval

    def _get_entry_key(self, entry: dict[str, Any]) -> EntryKey:
        """
        Get the unique key for an outbox entry.

        Parameters
        ----------
        entry : dict
            An outbox entry dictionary.

        Returns
        -------
        EntryKey
            A tuple of (source_table, source_watermark_id).
        """
        return (entry["source_table"], entry["source_watermark_id"])

    def _run_iteration(self) -> None:
        """
        Execute one iteration of the Kafka sender loop.

        Fetches entries from the outbox, sends them to Kafka, and handles
        success/failure tracking with exponential backoff for retries.
        """
        # 1. Fetch batch from outbox
        entries = self._db.fetch_outbox_batch(
            self._config.kafka_sender_batch_size,
            self._config.source_table,
        )

        if not entries:
            return

        # 2. Track delivery status per entry using (source_table, source_watermark_id) as key
        succeeded: list[EntryKey] = []
        failed: dict[EntryKey, str] = {}
        lock = Lock()

        def make_callback(entry_key: EntryKey) -> Callable[[Any, Any], None]:
            def on_delivery(err: Any, msg: Any) -> None:
                with lock:
                    if err:
                        failed[entry_key] = str(err)
                    else:
                        succeeded.append(entry_key)

            return on_delivery

        # 3. Send all messages with delivery callbacks
        skipped_max_retries: list[EntryKey] = []
        for entry in entries:
            entry_key = self._get_entry_key(entry)

            # Skip entries that have exceeded max retries
            if entry["retry_count"] >= self._config.kafka_max_retries:
                self._logger.error(
                    f"Entry {entry_key} exceeded max retries ({self._config.kafka_max_retries}), "
                    "marking as permanently failed"
                )
                skipped_max_retries.append(entry_key)
                continue

            try:
                payload = entry["payload"]
                if isinstance(payload, bytes):
                    payload_bytes = payload
                elif isinstance(payload, str):
                    payload_bytes = payload.encode("utf-8")
                elif isinstance(payload, dict):
                    # SingleStoreDB returns JSON columns as dicts
                    payload_bytes = json.dumps(payload).encode("utf-8")
                else:
                    payload_bytes = str(payload).encode("utf-8")

                key_bytes = None
                if entry["kafka_key"]:
                    key_bytes = entry["kafka_key"].encode("utf-8")

                self._producer.send(
                    topic=entry["kafka_topic"],
                    value=payload_bytes,
                    key=key_bytes,
                    on_delivery=make_callback(entry_key),
                )
            except Exception as e:
                with lock:
                    failed[entry_key] = str(e)

        # 4. Flush and wait for all deliveries
        try:
            remaining = self._producer.flush(timeout=30.0)
            if remaining > 0:
                self._logger.warning(f"{remaining} messages not delivered in time")
                # Mark undelivered as failed (with lock to avoid race with callbacks)
                with lock:
                    delivered_keys = set(succeeded) | set(failed.keys())
                    for entry in entries:
                        entry_key = self._get_entry_key(entry)
                        if entry_key not in delivered_keys:
                            failed[entry_key] = "Flush timeout"
        except Exception as e:
            self._logger.error(f"Flush failed: {e}")
            # Mark all pending as failed (with lock to avoid race with callbacks)
            with lock:
                delivered_keys = set(succeeded)
                for entry in entries:
                    entry_key = self._get_entry_key(entry)
                    if entry_key not in delivered_keys:
                        failed[entry_key] = str(e)

        # 5. Delete succeeded entries and permanently failed entries
        entries_to_delete = succeeded + skipped_max_retries
        if entries_to_delete:
            self._db.delete_outbox_entries(entries_to_delete)
            if succeeded:
                self._logger.info(f"Successfully sent {len(succeeded)} messages")
            if skipped_max_retries:
                self._logger.warning(
                    f"Deleted {len(skipped_max_retries)} permanently failed messages"
                )
            self._backoff = self._config.kafka_retry_backoff_base  # Reset backoff

        # 6. Update error info for failed entries
        for entry_key, error in failed.items():
            source_table, source_watermark_id = entry_key
            self._db.update_outbox_error(source_table, source_watermark_id, error)

        # 7. If failures, apply backoff
        if failed:
            # Log first error for debugging
            first_error = next(iter(failed.values()))
            backoff_secs = self._backoff
            self._logger.warning(
                f"{len(failed)} messages failed (first error: {first_error}), "
                f"backing off {backoff_secs:.1f}s"
            )
            time.sleep(self._backoff)
            self._backoff = min(
                self._backoff * 2,
                self._config.kafka_retry_backoff_max,
            )
