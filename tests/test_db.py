"""Unit tests for db.py - Database class and helper functions."""

from unittest.mock import MagicMock, patch

import pytest

from kafka_row_sender.config import InitSettings, Settings
from kafka_row_sender.db import (
    Database,
    InitResult,
    InitStatus,
    _quote_identifier,
    init_tables,
)


class TestQuoteIdentifier:
    """Tests for the _quote_identifier helper function."""

    def test_simple_identifier(self) -> None:
        """Test quoting a simple identifier."""
        result = _quote_identifier("table_name")
        assert result == "`table_name`"

    def test_identifier_with_backtick(self) -> None:
        """Test quoting an identifier containing a backtick."""
        result = _quote_identifier("table`name")
        assert result == "`table``name`"

    def test_identifier_with_multiple_backticks(self) -> None:
        """Test quoting an identifier with multiple backticks."""
        result = _quote_identifier("ta`ble`na`me")
        assert result == "`ta``ble``na``me`"

    def test_identifier_with_spaces(self) -> None:
        """Test quoting an identifier with spaces."""
        result = _quote_identifier("table name")
        assert result == "`table name`"

    def test_identifier_with_special_chars(self) -> None:
        """Test quoting an identifier with special characters."""
        result = _quote_identifier("table-name.test")
        assert result == "`table-name.test`"

    def test_empty_identifier_raises_error(self) -> None:
        """Test that empty identifier raises ValueError."""
        with pytest.raises(ValueError, match="Empty identifier is not allowed"):
            _quote_identifier("")


class TestDatabaseInit:
    """Tests for Database initialization."""

    def test_init_stores_config(self, mock_settings: Settings) -> None:
        """Test that Database stores the config."""
        db = Database(mock_settings)
        assert db._config is mock_settings

    def test_init_creates_connection_params(self, mock_settings: Settings) -> None:
        """Test that Database creates correct connection params."""
        db = Database(mock_settings)
        assert db._connection_params["host"] == mock_settings.db_host
        assert db._connection_params["port"] == mock_settings.db_port
        assert db._connection_params["user"] == mock_settings.db_user
        assert db._connection_params["password"] == mock_settings.db_password
        assert db._connection_params["database"] == mock_settings.db_name
        assert db._connection_params["autocommit"] is False
        assert db._connection_params["connect_timeout"] == mock_settings.db_connect_timeout


class TestDatabaseConnection:
    """Tests for Database connection methods."""

    @patch("kafka_row_sender.db.s2.connect")
    def test_get_connection(self, mock_connect: MagicMock, mock_settings: Settings) -> None:
        """Test _get_connection creates a new connection."""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        db = Database(mock_settings)
        result = db._get_connection()

        assert result is mock_conn
        mock_connect.assert_called_once_with(**db._connection_params)

    @patch("kafka_row_sender.db.s2.connect")
    def test_connection_context_manager(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test connection context manager yields and closes connection."""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        db = Database(mock_settings)
        with db.connection() as conn:
            assert conn is mock_conn

        mock_conn.close.assert_called_once()

    @patch("kafka_row_sender.db.s2.connect")
    def test_connection_closes_on_exception(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test connection is closed even when exception occurs."""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn

        db = Database(mock_settings)
        with pytest.raises(RuntimeError), db.connection():
            raise RuntimeError("test error")

        mock_conn.close.assert_called_once()


class TestDatabaseTransaction:
    """Tests for Database transaction methods."""

    @patch("kafka_row_sender.db.s2.connect")
    def test_transaction_commits_on_success(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test transaction commits when no exception occurs."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor

        db = Database(mock_settings)
        with db.transaction() as cursor:
            cursor.execute("SELECT 1")

        mock_conn.commit.assert_called_once()
        mock_conn.rollback.assert_not_called()
        mock_cursor.close.assert_called_once()
        mock_conn.close.assert_called_once()

    @patch("kafka_row_sender.db.s2.connect")
    def test_transaction_rollbacks_on_exception(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test transaction rolls back when exception occurs."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor

        db = Database(mock_settings)
        with pytest.raises(RuntimeError), db.transaction():
            raise RuntimeError("test error")

        mock_conn.rollback.assert_called_once()
        mock_conn.commit.assert_not_called()
        mock_cursor.close.assert_called_once()
        mock_conn.close.assert_called_once()


class TestGetCurrentWatermark:
    """Tests for get_current_watermark method."""

    @patch("kafka_row_sender.db.s2.connect")
    def test_returns_watermark_when_exists(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test returns watermark value when row exists."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = (12345,)

        db = Database(mock_settings)
        result = db.get_current_watermark("test_table")

        assert result == 12345
        mock_cursor.execute.assert_called_once()
        assert "test_table" in str(mock_cursor.execute.call_args)

    @patch("kafka_row_sender.db.s2.connect")
    def test_returns_zero_when_not_exists(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test returns 0 when no watermark exists."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.return_value = None

        db = Database(mock_settings)
        result = db.get_current_watermark("test_table")

        assert result == 0


class TestFetchNewRows:
    """Tests for fetch_new_rows method."""

    @patch("kafka_row_sender.db.s2.connect")
    def test_fetches_rows_with_columns(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test fetching rows with specific columns."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.description = [("id",), ("name",)]
        mock_cursor.fetchall.return_value = [(1, "test1"), (2, "test2")]

        db = Database(mock_settings)
        result = db.fetch_new_rows(
            source_table="test_table",
            watermark_column="id",
            last_watermark=0,
            batch_size=100,
            columns=["id", "name"],
        )

        assert len(result) == 2
        assert result[0] == {"id": 1, "name": "test1"}
        assert result[1] == {"id": 2, "name": "test2"}

    @patch("kafka_row_sender.db.s2.connect")
    def test_fetches_all_columns_when_none(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test fetching all columns when columns is None."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.description = [("col1",), ("col2",), ("col3",)]
        mock_cursor.fetchall.return_value = []

        db = Database(mock_settings)
        db.fetch_new_rows(
            source_table="test_table",
            watermark_column="id",
            last_watermark=0,
            batch_size=100,
            columns=None,
        )

        # Verify * is used in query
        call_args = mock_cursor.execute.call_args[0][0]
        assert "SELECT *" in call_args

    @patch("kafka_row_sender.db.s2.connect")
    def test_returns_empty_list_when_no_rows(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test returns empty list when no new rows."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.description = [("id",)]
        mock_cursor.fetchall.return_value = []

        db = Database(mock_settings)
        result = db.fetch_new_rows(
            source_table="test_table",
            watermark_column="id",
            last_watermark=1000,
            batch_size=100,
        )

        assert result == []


class TestInsertOutboxBatch:
    """Tests for insert_outbox_batch method."""

    def test_does_nothing_when_rows_empty(self, mock_settings: Settings) -> None:
        """Test that nothing is done when rows list is empty."""
        mock_cursor = MagicMock()

        db = Database(mock_settings)
        db.insert_outbox_batch(
            cursor=mock_cursor,
            rows=[],
            source_table="test_table",
            kafka_topic="test_topic",
            watermark_column="id",
        )

        mock_cursor.execute.assert_not_called()

    def test_inserts_rows_without_key_column(self, mock_settings: Settings) -> None:
        """Test inserting rows without a key column."""
        mock_cursor = MagicMock()
        rows = [{"id": 1, "data": "test1"}, {"id": 2, "data": "test2"}]

        db = Database(mock_settings)
        db.insert_outbox_batch(
            cursor=mock_cursor,
            rows=rows,
            source_table="test_table",
            kafka_topic="test_topic",
            watermark_column="id",
            key_column=None,
        )

        assert mock_cursor.execute.call_count == 2

    def test_inserts_rows_with_key_column(self, mock_settings: Settings) -> None:
        """Test inserting rows with a key column."""
        mock_cursor = MagicMock()
        rows = [{"id": 1, "user_id": "u1", "data": "test"}]

        db = Database(mock_settings)
        db.insert_outbox_batch(
            cursor=mock_cursor,
            rows=rows,
            source_table="test_table",
            kafka_topic="test_topic",
            watermark_column="id",
            key_column="user_id",
        )

        # Verify the key was included in the insert
        call_args = mock_cursor.execute.call_args[0][1]
        assert "u1" in call_args


class TestUpdateWatermark:
    """Tests for update_watermark method."""

    def test_updates_watermark(self, mock_settings: Settings) -> None:
        """Test updating the watermark value."""
        mock_cursor = MagicMock()

        db = Database(mock_settings)
        db.update_watermark(
            cursor=mock_cursor,
            source_table="test_table",
            new_watermark=12345,
        )

        mock_cursor.execute.assert_called_once()
        call_args = mock_cursor.execute.call_args[0][1]
        assert "test_table" in call_args
        assert 12345 in call_args


class TestFetchOutboxBatch:
    """Tests for fetch_outbox_batch method."""

    @patch("kafka_row_sender.db.s2.connect")
    def test_fetches_batch(self, mock_connect: MagicMock, mock_settings: Settings) -> None:
        """Test fetching outbox batch."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.description = [
            ("source_table",),
            ("source_watermark_id",),
            ("kafka_topic",),
            ("kafka_key",),
            ("payload",),
            ("retry_count",),
        ]
        mock_cursor.fetchall.return_value = [
            ("test_table", 1, "test_topic", "key1", '{"id": 1}', 0),
        ]

        db = Database(mock_settings)
        result = db.fetch_outbox_batch(100, "test_table")

        assert len(result) == 1
        assert result[0]["source_table"] == "test_table"
        assert result[0]["source_watermark_id"] == 1
        assert result[0]["kafka_topic"] == "test_topic"
        # Verify query includes source_table filter
        query = mock_cursor.execute.call_args[0][0]
        assert "WHERE source_table = %s" in query
        params = mock_cursor.execute.call_args[0][1]
        assert params == ("test_table", 100)

    @patch("kafka_row_sender.db.s2.connect")
    def test_returns_empty_when_no_entries(
        self, mock_connect: MagicMock, mock_settings: Settings
    ) -> None:
        """Test returns empty list when outbox is empty."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.description = [
            ("source_table",),
            ("source_watermark_id",),
            ("kafka_topic",),
            ("kafka_key",),
            ("payload",),
            ("retry_count",),
        ]
        mock_cursor.fetchall.return_value = []

        db = Database(mock_settings)
        result = db.fetch_outbox_batch(100, "test_table")

        assert result == []


class TestDeleteOutboxEntries:
    """Tests for delete_outbox_entries method."""

    def test_does_nothing_when_keys_empty(self, mock_settings: Settings) -> None:
        """Test that nothing is done when keys list is empty."""
        with patch("kafka_row_sender.db.s2.connect") as mock_connect:
            mock_conn = MagicMock()
            mock_connect.return_value = mock_conn

            db = Database(mock_settings)
            db.delete_outbox_entries([])

            mock_connect.assert_not_called()

    @patch("kafka_row_sender.db.s2.connect")
    def test_deletes_entries(self, mock_connect: MagicMock, mock_settings: Settings) -> None:
        """Test deleting outbox entries."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        db = Database(mock_settings)
        db.delete_outbox_entries([("table1", 1), ("table1", 2)])

        mock_cursor.execute.assert_called_once()
        mock_conn.commit.assert_called_once()


class TestUpdateOutboxError:
    """Tests for update_outbox_error method."""

    @patch("kafka_row_sender.db.s2.connect")
    def test_updates_error_info(self, mock_connect: MagicMock, mock_settings: Settings) -> None:
        """Test updating error information."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        db = Database(mock_settings)
        db.update_outbox_error("test_table", 123, "Connection failed")

        mock_cursor.execute.assert_called_once()
        call_args = mock_cursor.execute.call_args[0][1]
        assert "Connection failed" in call_args
        assert "test_table" in call_args
        assert 123 in call_args
        mock_conn.commit.assert_called_once()

    @patch("kafka_row_sender.db.s2.connect")
    def test_truncates_long_error(self, mock_connect: MagicMock, mock_settings: Settings) -> None:
        """Test that long error messages are truncated."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)

        long_error = "x" * 2000
        db = Database(mock_settings)
        db.update_outbox_error("test_table", 123, long_error)

        call_args = mock_cursor.execute.call_args[0][1]
        # First param is the error message
        error_in_call = call_args[0]
        assert len(error_in_call) == 1000


class TestInitResult:
    """Tests for the InitResult dataclass."""

    def test_all_existed_true(self) -> None:
        """Test all_existed returns True when both tables existed."""
        result = InitResult(
            watermark_status=InitStatus.ALREADY_EXISTS,
            outbox_status=InitStatus.ALREADY_EXISTS,
        )
        assert result.all_existed is True
        assert result.any_created is False

    def test_all_existed_false_when_watermark_created(self) -> None:
        """Test all_existed returns False when watermark was created."""
        result = InitResult(
            watermark_status=InitStatus.CREATED,
            outbox_status=InitStatus.ALREADY_EXISTS,
        )
        assert result.all_existed is False
        assert result.any_created is True

    def test_all_existed_false_when_outbox_created(self) -> None:
        """Test all_existed returns False when outbox was created."""
        result = InitResult(
            watermark_status=InitStatus.ALREADY_EXISTS,
            outbox_status=InitStatus.CREATED,
        )
        assert result.all_existed is False
        assert result.any_created is True

    def test_any_created_true_when_both_created(self) -> None:
        """Test any_created returns True when both tables were created."""
        result = InitResult(
            watermark_status=InitStatus.CREATED,
            outbox_status=InitStatus.CREATED,
        )
        assert result.all_existed is False
        assert result.any_created is True


class TestInitTables:
    """Tests for the init_tables function."""

    @patch("kafka_row_sender.db.s2.connect")
    def test_creates_both_tables_when_missing(
        self, mock_connect: MagicMock, mock_init_settings: InitSettings
    ) -> None:
        """Test that both tables are created when they don't exist."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        # Both tables don't exist
        mock_cursor.fetchone.side_effect = [(0,), (0,)]

        result = init_tables(mock_init_settings)

        assert result.watermark_status == InitStatus.CREATED
        assert result.outbox_status == InitStatus.CREATED
        # Check that CREATE TABLE was called twice
        create_calls = [
            call
            for call in mock_cursor.execute.call_args_list
            if "CREATE ROWSTORE TABLE" in str(call)
        ]
        assert len(create_calls) == 2
        mock_conn.close.assert_called_once()

    @patch("kafka_row_sender.db.s2.connect")
    def test_skips_existing_tables(
        self, mock_connect: MagicMock, mock_init_settings: InitSettings
    ) -> None:
        """Test that existing tables are not recreated."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        # Both tables exist
        mock_cursor.fetchone.side_effect = [(1,), (1,)]

        result = init_tables(mock_init_settings)

        assert result.watermark_status == InitStatus.ALREADY_EXISTS
        assert result.outbox_status == InitStatus.ALREADY_EXISTS
        assert result.all_existed is True
        # Only SELECT queries should be called (no CREATE)
        create_calls = [
            call
            for call in mock_cursor.execute.call_args_list
            if "CREATE ROWSTORE TABLE" in str(call)
        ]
        assert len(create_calls) == 0
        mock_conn.close.assert_called_once()

    @patch("kafka_row_sender.db.s2.connect")
    def test_creates_only_missing_watermark_table(
        self, mock_connect: MagicMock, mock_init_settings: InitSettings
    ) -> None:
        """Test that only missing watermark table is created."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        # Watermark doesn't exist, outbox exists
        mock_cursor.fetchone.side_effect = [(0,), (1,)]

        result = init_tables(mock_init_settings)

        assert result.watermark_status == InitStatus.CREATED
        assert result.outbox_status == InitStatus.ALREADY_EXISTS
        # Only one CREATE TABLE should be called
        create_calls = [
            call
            for call in mock_cursor.execute.call_args_list
            if "CREATE ROWSTORE TABLE" in str(call)
        ]
        assert len(create_calls) == 1

    @patch("kafka_row_sender.db.s2.connect")
    def test_creates_only_missing_outbox_table(
        self, mock_connect: MagicMock, mock_init_settings: InitSettings
    ) -> None:
        """Test that only missing outbox table is created."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        # Watermark exists, outbox doesn't exist
        mock_cursor.fetchone.side_effect = [(1,), (0,)]

        result = init_tables(mock_init_settings)

        assert result.watermark_status == InitStatus.ALREADY_EXISTS
        assert result.outbox_status == InitStatus.CREATED
        # Only one CREATE TABLE should be called
        create_calls = [
            call
            for call in mock_cursor.execute.call_args_list
            if "CREATE ROWSTORE TABLE" in str(call)
        ]
        assert len(create_calls) == 1

    @patch("kafka_row_sender.db.s2.connect")
    def test_raises_on_connection_failure(
        self, mock_connect: MagicMock, mock_init_settings: InitSettings
    ) -> None:
        """Test that RuntimeError is raised when connection fails."""
        mock_connect.side_effect = Exception("Connection refused")

        with pytest.raises(RuntimeError, match="Cannot connect to database"):
            init_tables(mock_init_settings)

    @patch("kafka_row_sender.db.s2.connect")
    def test_closes_connection_on_success(
        self, mock_connect: MagicMock, mock_init_settings: InitSettings
    ) -> None:
        """Test that connection is closed after successful init."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.side_effect = [(0,), (0,)]

        init_tables(mock_init_settings)

        mock_conn.close.assert_called_once()

    @patch("kafka_row_sender.db.s2.connect")
    def test_closes_connection_on_error(
        self, mock_connect: MagicMock, mock_init_settings: InitSettings
    ) -> None:
        """Test that connection is closed even when an error occurs."""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value.__enter__ = MagicMock(return_value=mock_cursor)
        mock_conn.cursor.return_value.__exit__ = MagicMock(return_value=False)
        mock_cursor.fetchone.side_effect = Exception("Query failed")

        with pytest.raises(Exception, match="Query failed"):
            init_tables(mock_init_settings)

        mock_conn.close.assert_called_once()
