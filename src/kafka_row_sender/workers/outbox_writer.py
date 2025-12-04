"""Outbox writer worker - reads source table and writes to outbox."""

from threading import Event

from kafka_row_sender.config import Settings
from kafka_row_sender.db import Database
from kafka_row_sender.workers.base import BaseWorker


class OutboxWriterWorker(BaseWorker):
    """
    Read new rows from source table and write to outbox.

    This worker reads rows from the source table that have a watermark
    greater than the last processed watermark, inserts them into the
    outbox table, and updates the watermark atomically in a single transaction.

    Parameters
    ----------
    db : Database
        Database connection for reading and writing.
    config : Settings
        Application settings.
    stop_event : Event
        Threading event to signal the worker to stop.

    Attributes
    ----------
    _db : Database
        Database connection instance.
    _config : Settings
        Configuration settings.
    """

    def __init__(self, db: Database, config: Settings, stop_event: Event):
        super().__init__("outbox_writer", stop_event)
        self._db = db
        self._config = config

    def _get_poll_interval(self) -> float:
        """
        Return the poll interval for this worker.

        Returns
        -------
        float
            The configured poll interval in seconds.
        """
        return self._config.outbox_writer_poll_interval

    def _run_iteration(self) -> None:
        """
        Execute one iteration of the outbox writer loop.

        Fetches new rows from the source table, inserts them into the
        outbox table, and updates the watermark atomically.
        """
        # 1. Get current watermark
        current_watermark = self._db.get_current_watermark(self._config.source_table)

        # 2. Fetch new rows from source
        rows = self._db.fetch_new_rows(
            source_table=self._config.source_table,
            watermark_column=self._config.source_watermark_column,
            last_watermark=current_watermark,
            batch_size=self._config.outbox_writer_batch_size,
            columns=self._config.get_source_columns_list(),
        )

        if not rows:
            return  # Nothing to process

        # 3. Calculate max watermark from fetched rows
        max_watermark = max(row[self._config.source_watermark_column] for row in rows)

        # 4. Atomic transaction: insert outbox + update watermark
        with self._db.transaction() as cursor:
            self._db.insert_outbox_batch(
                cursor=cursor,
                rows=rows,
                source_table=self._config.source_table,
                kafka_topic=self._config.kafka_topic,
                watermark_column=self._config.source_watermark_column,
                key_column=self._config.kafka_key_column,
            )
            self._db.update_watermark(
                cursor=cursor,
                source_table=self._config.source_table,
                new_watermark=max_watermark,
            )

        self._logger.info(
            f"Processed {len(rows)} rows, watermark: {current_watermark} -> {max_watermark}"
        )
