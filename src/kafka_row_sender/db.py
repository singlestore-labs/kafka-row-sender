"""Database operations for SingleStoreDB."""

from __future__ import annotations

import logging
from contextlib import contextmanager
from dataclasses import dataclass
from enum import Enum
from typing import TYPE_CHECKING, Any

import singlestoredb as s2

from kafka_row_sender.serializers import RowSerializer

if TYPE_CHECKING:
    from collections.abc import Generator

    from kafka_row_sender.config import InitSettings, Settings


class InitStatus(Enum):
    """Status of table initialization."""

    CREATED = "created"
    ALREADY_EXISTS = "already_exists"


@dataclass
class InitResult:
    """Result of table initialization."""

    watermark_status: InitStatus
    outbox_status: InitStatus

    @property
    def all_existed(self) -> bool:
        """Return True if both tables already existed."""
        return (
            self.watermark_status == InitStatus.ALREADY_EXISTS
            and self.outbox_status == InitStatus.ALREADY_EXISTS
        )

    @property
    def any_created(self) -> bool:
        """Return True if any table was created."""
        return (
            self.watermark_status == InitStatus.CREATED or self.outbox_status == InitStatus.CREATED
        )


# SQL schema for infrastructure tables
WATERMARK_TABLE_SQL = """
CREATE ROWSTORE TABLE IF NOT EXISTS {table_name} (
    source_table VARCHAR(255) NOT NULL PRIMARY KEY,
    last_watermark_id BIGINT NOT NULL DEFAULT 0,
    updated_at DATETIME(6) DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6)
)
"""

OUTBOX_TABLE_SQL = """
CREATE ROWSTORE TABLE IF NOT EXISTS {table_name} (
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
"""


def get_init_sql(watermark_table: str, outbox_table: str) -> str:
    """
    Generate the SQL statements to initialize the infrastructure tables.

    Parameters
    ----------
    watermark_table : str
        Name for the watermark tracking table.
    outbox_table : str
        Name for the outbox table.

    Returns
    -------
    str
        SQL statements to create both tables.
    """
    quoted_watermark = _quote_identifier(watermark_table)
    quoted_outbox = _quote_identifier(outbox_table)

    watermark_sql = WATERMARK_TABLE_SQL.format(table_name=quoted_watermark).strip()
    outbox_sql = OUTBOX_TABLE_SQL.format(table_name=quoted_outbox).strip()

    return f"{watermark_sql};\n\n{outbox_sql};"


def init_tables(config: InitSettings) -> InitResult:
    """
    Initialize the infrastructure tables for kafka-row-sender.

    Creates the watermark and outbox tables if they don't exist.

    Parameters
    ----------
    config : InitSettings
        Configuration containing database connection and table names.

    Returns
    -------
    InitResult
        Result indicating whether each table was created or already existed.

    Raises
    ------
    RuntimeError
        If the database cannot be reached or table creation fails.
    """
    logger = logging.getLogger(__name__)
    connection_params = {
        "host": config.db_host,
        "port": config.db_port,
        "user": config.db_user,
        "password": config.db_password,
        "database": config.db_name,
        "autocommit": True,
        "connect_timeout": config.db_connect_timeout,
    }

    try:
        conn = s2.connect(**connection_params)
    except Exception as e:
        raise RuntimeError(f"Cannot connect to database '{config.db_name}': {e}") from e

    try:
        with conn.cursor() as cursor:
            # Check if watermark table exists
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
                """,
                (config.db_name, config.watermark_table),
            )
            watermark_exists = cursor.fetchone()[0] > 0

            # Check if outbox table exists
            cursor.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_schema = %s AND table_name = %s
                """,
                (config.db_name, config.outbox_table),
            )
            outbox_exists = cursor.fetchone()[0] > 0

            # Create tables if needed
            if watermark_exists:
                watermark_status = InitStatus.ALREADY_EXISTS
                logger.info(f"Table '{config.watermark_table}' already exists")
            else:
                quoted_watermark = _quote_identifier(config.watermark_table)
                cursor.execute(WATERMARK_TABLE_SQL.format(table_name=quoted_watermark))
                watermark_status = InitStatus.CREATED
                logger.info(f"Created table '{config.watermark_table}'")

            if outbox_exists:
                outbox_status = InitStatus.ALREADY_EXISTS
                logger.info(f"Table '{config.outbox_table}' already exists")
            else:
                quoted_outbox = _quote_identifier(config.outbox_table)
                cursor.execute(OUTBOX_TABLE_SQL.format(table_name=quoted_outbox))
                outbox_status = InitStatus.CREATED
                logger.info(f"Created table '{config.outbox_table}'")

            return InitResult(
                watermark_status=watermark_status,
                outbox_status=outbox_status,
            )
    finally:
        conn.close()


def _quote_identifier(name: str) -> str:
    """
    Quote a SQL identifier with backticks.

    Any backticks in the identifier are escaped by doubling them.
    This allows identifiers to contain any characters.

    Parameters
    ----------
    name : str
        The identifier to quote.

    Returns
    -------
    str
        The quoted identifier with backticks escaped.

    Raises
    ------
    ValueError
        If the identifier is empty.
    """
    if not name:
        raise ValueError("Empty identifier is not allowed")
    # Escape backticks by doubling them
    escaped = name.replace("`", "``")
    return f"`{escaped}`"


class Database:
    """
    Database connection pool and operations for the outbox pattern.

    Provides methods for reading from source tables, managing the outbox table,
    and tracking watermarks for exactly-once message delivery.

    Parameters
    ----------
    config : Settings
        Application settings containing database connection parameters.

    Attributes
    ----------
    _config : Settings
        The configuration settings.
    _logger : logging.Logger
        Logger instance for this class.
    _connection_params : dict
        Database connection parameters.
    """

    def __init__(self, config: Settings):
        self._config = config
        self._logger = logging.getLogger(__name__)
        self._connection_params = {
            "host": config.db_host,
            "port": config.db_port,
            "user": config.db_user,
            "password": config.db_password,
            "database": config.db_name,
            "autocommit": False,
            "connect_timeout": config.db_connect_timeout,
        }

    def _get_connection(self) -> Any:
        """
        Get a new database connection.

        Returns
        -------
        Any
            A new SingleStoreDB connection.
        """
        return s2.connect(**self._connection_params)

    @contextmanager
    def connection(self) -> Generator[Any, None, None]:
        """
        Get a connection as a context manager.

        Yields
        ------
        Any
            A database connection that will be closed when the context exits.
        """
        conn = self._get_connection()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def transaction(self) -> Generator[Any, None, None]:
        """
        Execute operations in a transaction, yielding a cursor.

        Automatically commits on success or rolls back on exception.

        Yields
        ------
        Any
            A database cursor for executing queries within the transaction.
        """
        with self.connection() as conn:
            cursor = conn.cursor()
            try:
                yield cursor
                conn.commit()
            except Exception:
                conn.rollback()
                raise
            finally:
                cursor.close()

    def validate_tables_exist(self) -> None:
        """
        Validate that the database and all required tables exist.

        Raises
        ------
        RuntimeError
            If the database cannot be reached or any required table does not exist.
        """
        required_tables = [
            ("source_table", self._config.source_table),
            ("watermark_table", self._config.watermark_table),
            ("outbox_table", self._config.outbox_table),
        ]

        try:
            conn = self._get_connection()
        except Exception as e:
            raise RuntimeError(f"Cannot connect to database '{self._config.db_name}': {e}") from e

        missing = []
        try:
            with conn.cursor() as cursor:
                for config_name, table_name in required_tables:
                    cursor.execute(
                        """
                        SELECT COUNT(*)
                        FROM information_schema.tables
                        WHERE table_schema = %s AND table_name = %s
                        """,
                        (self._config.db_name, table_name),
                    )
                    if cursor.fetchone()[0] == 0:
                        missing.append(f"{config_name} '{table_name}'")
        finally:
            conn.close()

        if missing:
            raise RuntimeError(f"Missing required tables: {', '.join(missing)}")

    def get_current_watermark(self, source_table: str) -> int:
        """
        Get the last processed watermark for a source table.

        Parameters
        ----------
        source_table : str
            The name of the source table.

        Returns
        -------
        int
            The last processed watermark ID, or 0 if no watermark exists.
        """
        watermark_table = _quote_identifier(self._config.watermark_table)
        with self.connection() as conn, conn.cursor() as cursor:
            # Table name is quoted via _quote_identifier above
            cursor.execute(
                f"""
                    SELECT last_watermark_id
                    FROM {watermark_table}
                    WHERE source_table = %s
                    """,  # nosec B608
                (source_table,),
            )
            row = cursor.fetchone()
            return row[0] if row else 0

    def fetch_new_rows(
        self,
        source_table: str,
        watermark_column: str,
        last_watermark: int,
        batch_size: int,
        columns: list[str] | None = None,
    ) -> list[dict[str, Any]]:
        """
        Fetch rows with watermark greater than the last watermark.

        Parameters
        ----------
        source_table : str
            The name of the source table to read from.
        watermark_column : str
            The column name used for watermark tracking.
        last_watermark : int
            The last processed watermark ID.
        batch_size : int
            Maximum number of rows to fetch.
        columns : list of str or None, optional
            List of columns to fetch, or None for all columns.

        Returns
        -------
        list of dict
            List of row dictionaries with column names as keys.
        """
        # Validate and quote all identifiers to prevent SQL injection
        quoted_table = _quote_identifier(source_table)
        quoted_watermark = _quote_identifier(watermark_column)

        column_list = ", ".join(_quote_identifier(col) for col in columns) if columns else "*"

        # Identifiers are validated by _quote_identifier above
        query = f"""
            SELECT {column_list}
            FROM {quoted_table}
            WHERE {quoted_watermark} > %s
            ORDER BY {quoted_watermark}
            LIMIT %s
        """  # nosec B608

        with self.connection() as conn, conn.cursor() as cursor:
            cursor.execute(query, (last_watermark, batch_size))
            column_names = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()
            return [dict(zip(column_names, row, strict=True)) for row in rows]

    def insert_outbox_batch(
        self,
        cursor: Any,
        rows: list[dict[str, Any]],
        source_table: str,
        kafka_topic: str,
        watermark_column: str,
        key_column: str | None = None,
    ) -> None:
        """
        Insert batch of rows into outbox table within a transaction.

        Parameters
        ----------
        cursor : Any
            Database cursor from an active transaction.
        rows : list of dict
            List of row dictionaries to insert.
        source_table : str
            The name of the source table.
        kafka_topic : str
            The Kafka topic to send to.
        watermark_column : str
            The column name used for watermark tracking.
        key_column : str or None, optional
            Column to use as Kafka partition key, or None for no key.
        """
        if not rows:
            return

        outbox_table = _quote_identifier(self._config.outbox_table)
        # Table name is quoted via _quote_identifier above
        insert_query = f"""
            INSERT INTO {outbox_table}
            (source_table, source_watermark_id, kafka_topic, kafka_key, payload)
            VALUES (%s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE source_table = source_table
        """  # nosec B608

        for row in rows:
            watermark_id = row[watermark_column]
            kafka_key = str(row[key_column]) if key_column and key_column in row else None
            payload = RowSerializer.serialize(row)

            cursor.execute(
                insert_query,
                (source_table, watermark_id, kafka_topic, kafka_key, payload),
            )

    def update_watermark(
        self,
        cursor: Any,
        source_table: str,
        new_watermark: int,
    ) -> None:
        """
        Update the watermark to a new value within a transaction.

        Parameters
        ----------
        cursor : Any
            Database cursor from an active transaction.
        source_table : str
            The name of the source table.
        new_watermark : int
            The new watermark ID to set.
        """
        watermark_table = _quote_identifier(self._config.watermark_table)
        # Table name is quoted via _quote_identifier above
        cursor.execute(
            f"""
            INSERT INTO {watermark_table} (source_table, last_watermark_id)
            VALUES (%s, %s)
            ON DUPLICATE KEY UPDATE last_watermark_id = %s
            """,  # nosec B608
            (source_table, new_watermark, new_watermark),
        )

    def fetch_outbox_batch(self, batch_size: int, source_table: str) -> list[dict[str, Any]]:
        """
        Fetch oldest unprocessed outbox entries for a specific source table.

        Parameters
        ----------
        batch_size : int
            Maximum number of entries to fetch.
        source_table : str
            The source table to filter entries by.

        Returns
        -------
        list of dict
            List of outbox entry dictionaries ordered by creation time.
        """
        outbox_table = _quote_identifier(self._config.outbox_table)
        with self.connection() as conn, conn.cursor() as cursor:
            # Table name is quoted via _quote_identifier above
            cursor.execute(
                f"""
                    SELECT source_table, source_watermark_id, kafka_topic,
                           kafka_key, payload, retry_count
                    FROM {outbox_table}
                    WHERE source_table = %s
                    ORDER BY created_at
                    LIMIT %s
                    """,  # nosec B608
                (source_table, batch_size),
            )
            column_names = [desc[0] for desc in cursor.description]
            rows = cursor.fetchall()
            return [dict(zip(column_names, row, strict=True)) for row in rows]

    def delete_outbox_entries(self, keys: list[tuple[str, int]]) -> None:
        """
        Delete successfully sent entries from outbox.

        Parameters
        ----------
        keys : list of tuple
            List of (source_table, source_watermark_id) tuples to delete.
        """
        if not keys:
            return

        outbox_table = _quote_identifier(self._config.outbox_table)
        with self.connection() as conn, conn.cursor() as cursor:
            # Use batch DELETE with IN clause for better performance
            # Placeholders are safe (%s) - no user input in query structure
            # Table name is quoted via _quote_identifier above
            placeholders = ", ".join(["(%s, %s)"] * len(keys))
            query = f"""
                    DELETE FROM {outbox_table}
                    WHERE (source_table, source_watermark_id) IN ({placeholders})
                """  # nosec B608
            # Flatten the list of tuples into a flat list of parameters
            params = [item for pair in keys for item in pair]
            cursor.execute(query, params)
            conn.commit()

    def update_outbox_error(self, source_table: str, source_watermark_id: int, error: str) -> None:
        """
        Update retry count and last error for a failed entry.

        Parameters
        ----------
        source_table : str
            The source table name.
        source_watermark_id : int
            The watermark ID of the failed entry.
        error : str
            The error message to record (truncated to 1000 characters).
        """
        # Truncate error to prevent excessive storage
        max_error_length = 1000
        truncated_error = error[:max_error_length] if len(error) > max_error_length else error

        outbox_table = _quote_identifier(self._config.outbox_table)
        with self.connection() as conn, conn.cursor() as cursor:
            # Table name is quoted via _quote_identifier above
            cursor.execute(
                f"""
                    UPDATE {outbox_table}
                    SET retry_count = retry_count + 1, last_error = %s
                    WHERE source_table = %s AND source_watermark_id = %s
                    """,  # nosec B608
                (truncated_error, source_table, source_watermark_id),
            )
            conn.commit()
