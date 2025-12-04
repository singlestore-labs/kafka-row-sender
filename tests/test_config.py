"""Unit tests for config.py - Settings class."""

import pytest
from pydantic import ValidationError

from kafka_row_sender.config import Settings


class TestSettings:
    """Tests for the Settings class."""

    def test_settings_with_required_fields(self) -> None:
        """Test creating Settings with only required fields."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
        )
        assert settings.db_user == "user"
        assert settings.db_password == "pass"
        assert settings.db_name == "mydb"
        assert settings.source_table == "mytable"
        assert settings.kafka_topic == "mytopic"

    def test_settings_default_values(self) -> None:
        """Test that default values are applied correctly."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
        )
        assert settings.db_host == "localhost"
        assert settings.db_port == 3306
        assert settings.watermark_table == "kafka_row_sender_watermark"
        assert settings.outbox_table == "kafka_row_sender_outbox"
        assert settings.source_watermark_column == "WatermarkId"
        assert settings.source_columns is None
        assert settings.kafka_bootstrap_servers == "localhost:9092"
        assert settings.kafka_key_column is None
        assert settings.kafka_acks == "all"
        assert settings.kafka_enable_idempotence is True
        assert settings.outbox_writer_poll_interval == 1.0
        assert settings.outbox_writer_batch_size == 1000
        assert settings.kafka_sender_poll_interval == 0.5
        assert settings.kafka_sender_batch_size == 500
        assert settings.kafka_retry_backoff_base == 1.0
        assert settings.kafka_retry_backoff_max == 60.0
        assert settings.kafka_max_retries == 100
        assert settings.db_connect_timeout == 10
        assert settings.db_read_timeout == 30


class TestValidateSqlIdentifier:
    """Tests for SQL identifier validation."""

    def test_valid_source_table(self) -> None:
        """Test valid source_table value."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="valid_table",
            kafka_topic="mytopic",
        )
        assert settings.source_table == "valid_table"

    def test_empty_source_table_raises_error(self) -> None:
        """Test that empty source_table raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="",
                kafka_topic="mytopic",
            )
        assert "Identifier cannot be empty" in str(exc_info.value)

    def test_whitespace_source_table_raises_error(self) -> None:
        """Test that whitespace-only source_table raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="   ",
                kafka_topic="mytopic",
            )
        assert "Identifier cannot be empty" in str(exc_info.value)

    def test_empty_db_name_raises_error(self) -> None:
        """Test that empty db_name raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="",
                source_table="mytable",
                kafka_topic="mytopic",
            )
        assert "Identifier cannot be empty" in str(exc_info.value)

    def test_empty_watermark_table_raises_error(self) -> None:
        """Test that empty watermark_table raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                watermark_table="",
            )
        assert "Identifier cannot be empty" in str(exc_info.value)


class TestValidateOptionalSqlIdentifier:
    """Tests for optional SQL identifier validation."""

    def test_none_kafka_key_column_allowed(self) -> None:
        """Test that None kafka_key_column is allowed."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            kafka_key_column=None,
        )
        assert settings.kafka_key_column is None

    def test_valid_kafka_key_column(self) -> None:
        """Test valid kafka_key_column value."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            kafka_key_column="user_id",
        )
        assert settings.kafka_key_column == "user_id"

    def test_empty_kafka_key_column_raises_error(self) -> None:
        """Test that empty (not None) kafka_key_column raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                kafka_key_column="",
            )
        assert "Identifier cannot be empty" in str(exc_info.value)


class TestValidateBatchSize:
    """Tests for batch size validation."""

    def test_valid_batch_size(self) -> None:
        """Test valid batch size values."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            outbox_writer_batch_size=500,
            kafka_sender_batch_size=200,
        )
        assert settings.outbox_writer_batch_size == 500
        assert settings.kafka_sender_batch_size == 200

    def test_zero_batch_size_raises_error(self) -> None:
        """Test that zero batch size raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                outbox_writer_batch_size=0,
            )
        assert "Batch size must be positive" in str(exc_info.value)

    def test_negative_batch_size_raises_error(self) -> None:
        """Test that negative batch size raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                kafka_sender_batch_size=-10,
            )
        assert "Batch size must be positive" in str(exc_info.value)

    def test_batch_size_too_large_raises_error(self) -> None:
        """Test that batch size > 10000 raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                outbox_writer_batch_size=10001,
            )
        assert "Batch size too large" in str(exc_info.value)

    def test_max_batch_size_allowed(self) -> None:
        """Test that batch size of exactly 10000 is allowed."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            outbox_writer_batch_size=10000,
        )
        assert settings.outbox_writer_batch_size == 10000


class TestValidatePositiveFloat:
    """Tests for positive float validation."""

    def test_valid_poll_intervals(self) -> None:
        """Test valid poll interval values."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            outbox_writer_poll_interval=0.5,
            kafka_sender_poll_interval=2.0,
        )
        assert settings.outbox_writer_poll_interval == 0.5
        assert settings.kafka_sender_poll_interval == 2.0

    def test_zero_poll_interval_raises_error(self) -> None:
        """Test that zero poll interval raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                outbox_writer_poll_interval=0,
            )
        assert "Value must be positive" in str(exc_info.value)

    def test_negative_poll_interval_raises_error(self) -> None:
        """Test that negative poll interval raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                kafka_sender_poll_interval=-1.0,
            )
        assert "Value must be positive" in str(exc_info.value)

    def test_valid_backoff_values(self) -> None:
        """Test valid backoff values."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            kafka_retry_backoff_base=0.5,
            kafka_retry_backoff_max=30.0,
        )
        assert settings.kafka_retry_backoff_base == 0.5
        assert settings.kafka_retry_backoff_max == 30.0


class TestValidateSourceColumns:
    """Tests for source columns validation."""

    def test_none_source_columns_allowed(self) -> None:
        """Test that None source_columns is allowed."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            source_columns=None,
        )
        assert settings.source_columns is None

    def test_valid_source_columns(self) -> None:
        """Test valid comma-separated source_columns."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            source_columns="col1,col2,col3",
        )
        assert settings.source_columns == "col1,col2,col3"

    def test_source_columns_with_spaces(self) -> None:
        """Test source_columns with spaces around column names."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            source_columns="col1, col2 , col3",
        )
        assert settings.source_columns == "col1, col2 , col3"

    def test_empty_column_in_source_columns_raises_error(self) -> None:
        """Test that empty column name in source_columns raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                source_columns="col1,,col3",
            )
        assert "Column name cannot be empty" in str(exc_info.value)

    def test_trailing_comma_raises_error(self) -> None:
        """Test that trailing comma raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                source_columns="col1,col2,",
            )
        assert "Column name cannot be empty" in str(exc_info.value)


class TestGetSourceColumnsList:
    """Tests for get_source_columns_list method."""

    def test_returns_list_from_comma_separated(self) -> None:
        """Test that comma-separated columns are parsed to a list."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            source_columns="col1,col2,col3",
        )
        result = settings.get_source_columns_list()
        assert result == ["col1", "col2", "col3"]

    def test_strips_whitespace(self) -> None:
        """Test that whitespace is stripped from column names."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            source_columns="col1, col2 , col3",
        )
        result = settings.get_source_columns_list()
        assert result == ["col1", "col2", "col3"]

    def test_returns_none_when_not_set(self) -> None:
        """Test that None is returned when source_columns is not set."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            source_columns=None,
        )
        result = settings.get_source_columns_list()
        assert result is None


class TestValidateBackoffRange:
    """Tests for backoff range validation."""

    def test_valid_backoff_range(self) -> None:
        """Test valid backoff range where base <= max."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            kafka_retry_backoff_base=1.0,
            kafka_retry_backoff_max=60.0,
        )
        assert settings.kafka_retry_backoff_base == 1.0
        assert settings.kafka_retry_backoff_max == 60.0

    def test_equal_backoff_values_allowed(self) -> None:
        """Test that equal base and max backoff values are allowed."""
        settings = Settings(
            db_user="user",
            db_password="pass",
            db_name="mydb",
            source_table="mytable",
            kafka_topic="mytopic",
            kafka_retry_backoff_base=5.0,
            kafka_retry_backoff_max=5.0,
        )
        assert settings.kafka_retry_backoff_base == 5.0
        assert settings.kafka_retry_backoff_max == 5.0

    def test_base_greater_than_max_raises_error(self) -> None:
        """Test that backoff_base > backoff_max raises ValidationError."""
        with pytest.raises(ValidationError) as exc_info:
            Settings(
                db_user="user",
                db_password="pass",
                db_name="mydb",
                source_table="mytable",
                kafka_topic="mytopic",
                kafka_retry_backoff_base=100.0,
                kafka_retry_backoff_max=10.0,
            )
        assert "kafka_retry_backoff_base" in str(exc_info.value)
        assert "kafka_retry_backoff_max" in str(exc_info.value)
