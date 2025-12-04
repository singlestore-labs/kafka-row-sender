"""Configuration management using pydantic-settings."""

from pydantic import field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class InitSettings(BaseSettings):
    """
    Minimal settings for the `init` command.

    Only database connection settings are required to initialize the
    infrastructure tables.

    Attributes
    ----------
    db_host : str
        Database hostname.
    db_port : int
        Database port number.
    db_user : str
        Database username.
    db_password : str
        Database password.
    db_name : str
        Database name.
    db_connect_timeout : int
        Database connection timeout in seconds.
    watermark_table : str
        Name of the table used to store watermark tracking information.
    outbox_table : str
        Name of the table used to store pending outbox messages.
    """

    model_config = SettingsConfigDict(
        env_prefix="KAFKA_ROW_SENDER_",
        env_file=(".env", ".env.local"),
        env_file_encoding="utf-8",
        extra="ignore",  # Ignore extra fields from env (e.g., kafka settings)
    )

    # Database (SingleStoreDB)
    db_host: str = "localhost"
    db_port: int = 3306
    db_user: str
    db_password: str
    db_name: str
    db_connect_timeout: int = 10  # seconds

    # Internal table configuration
    watermark_table: str = "kafka_row_sender_watermark"
    outbox_table: str = "kafka_row_sender_outbox"

    @field_validator("db_name", "watermark_table", "outbox_table")
    @classmethod
    def validate_init_sql_identifier(cls, v: str) -> str:
        """
        Validate that the value is a non-empty SQL identifier.

        Parameters
        ----------
        v : str
            The value to validate.

        Returns
        -------
        str
            The validated value.

        Raises
        ------
        ValueError
            If the value is empty.
        """
        if not v or not v.strip():
            raise ValueError("Identifier cannot be empty")
        return v


class Settings(BaseSettings):
    """
    Application settings loaded from environment variables.

    All settings can be configured via environment variables with the
    ``KAFKA_ROW_SENDER_`` prefix.

    Attributes
    ----------
    db_host : str
        Database hostname.
    db_port : int
        Database port number.
    db_user : str
        Database username.
    db_password : str
        Database password.
    db_name : str
        Database name.
    watermark_table : str
        Name of the table used to store watermark tracking information.
    outbox_table : str
        Name of the table used to store pending outbox messages.
    source_table : str
        Name of the source table to read from.
    source_watermark_column : str
        Column name used for watermark tracking.
    source_columns : str or None
        Comma-separated list of columns to read, or None for all columns.
    kafka_bootstrap_servers : str
        Kafka bootstrap servers connection string.
    kafka_topic : str
        Kafka topic to send messages to.
    kafka_key_column : str or None
        Column to use as Kafka partition key, or None for no key.
    kafka_acks : str
        Kafka acknowledgment setting.
    kafka_enable_idempotence : bool
        Whether to enable Kafka idempotent producer.
    outbox_writer_poll_interval : float
        Poll interval in seconds for the outbox writer worker.
    outbox_writer_batch_size : int
        Batch size for the outbox writer worker.
    kafka_sender_poll_interval : float
        Poll interval in seconds for the Kafka sender worker.
    kafka_sender_batch_size : int
        Batch size for the Kafka sender worker.
    kafka_retry_backoff_base : float
        Base backoff time in seconds for Kafka retries.
    kafka_retry_backoff_max : float
        Maximum backoff time in seconds for Kafka retries.
    kafka_max_retries : int
        Maximum number of retries before marking as permanently failed.
    db_connect_timeout : int
        Database connection timeout in seconds.
    db_read_timeout : int
        Database read timeout in seconds.
    """

    model_config = SettingsConfigDict(
        env_prefix="KAFKA_ROW_SENDER_",
        env_file=(".env", ".env.local"),
        env_file_encoding="utf-8",
    )

    # Database (SingleStoreDB)
    db_host: str = "localhost"
    db_port: int = 3306
    db_user: str
    db_password: str
    db_name: str

    # Internal table configuration
    watermark_table: str = "kafka_row_sender_watermark"
    outbox_table: str = "kafka_row_sender_outbox"

    # Source table configuration
    source_table: str
    source_watermark_column: str = "WatermarkId"
    source_columns: str | None = None  # Comma-separated, None = all columns

    # Kafka
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_topic: str
    kafka_key_column: str | None = None  # Column to use as partition key
    kafka_acks: str = "all"
    kafka_enable_idempotence: bool = True

    # Worker settings
    outbox_writer_poll_interval: float = 1.0  # seconds
    outbox_writer_batch_size: int = 1000
    kafka_sender_poll_interval: float = 0.5  # seconds
    kafka_sender_batch_size: int = 500

    # Retry settings
    kafka_retry_backoff_base: float = 1.0  # seconds
    kafka_retry_backoff_max: float = 60.0  # seconds
    kafka_max_retries: int = 100  # max retries before marking as permanently failed

    # Database connection settings
    db_connect_timeout: int = 10  # seconds
    db_read_timeout: int = 30  # seconds

    @field_validator(
        "source_table", "source_watermark_column", "db_name", "watermark_table", "outbox_table"
    )
    @classmethod
    def validate_sql_identifier(cls, v: str) -> str:
        """
        Validate that the value is a non-empty SQL identifier.

        Parameters
        ----------
        v : str
            The value to validate.

        Returns
        -------
        str
            The validated value.

        Raises
        ------
        ValueError
            If the value is empty.
        """
        if not v or not v.strip():
            raise ValueError("Identifier cannot be empty")
        return v

    @field_validator("kafka_key_column")
    @classmethod
    def validate_optional_sql_identifier(cls, v: str | None) -> str | None:
        """
        Validate optional SQL identifier.

        Parameters
        ----------
        v : str or None
            The value to validate, or None.

        Returns
        -------
        str or None
            The validated value, or None if empty.
        """
        if v is None or not v.strip():
            return None
        return v

    @field_validator("outbox_writer_batch_size", "kafka_sender_batch_size")
    @classmethod
    def validate_batch_size(cls, v: int) -> int:
        """
        Validate batch size is positive and reasonable.

        Parameters
        ----------
        v : int
            The batch size to validate.

        Returns
        -------
        int
            The validated batch size.

        Raises
        ------
        ValueError
            If the batch size is not positive or exceeds 10000.
        """
        if v <= 0:
            raise ValueError("Batch size must be positive")
        if v > 10000:
            raise ValueError("Batch size too large (max 10000)")
        return v

    @field_validator(
        "outbox_writer_poll_interval",
        "kafka_sender_poll_interval",
        "kafka_retry_backoff_base",
        "kafka_retry_backoff_max",
    )
    @classmethod
    def validate_positive_float(cls, v: float) -> float:
        """
        Validate that intervals and timeouts are positive.

        Parameters
        ----------
        v : float
            The value to validate.

        Returns
        -------
        float
            The validated value.

        Raises
        ------
        ValueError
            If the value is not positive.
        """
        if v <= 0:
            raise ValueError("Value must be positive")
        return v

    @field_validator("source_columns")
    @classmethod
    def validate_source_columns(cls, v: str | None) -> str | None:
        """
        Validate that source_columns contains non-empty SQL identifiers.

        Parameters
        ----------
        v : str or None
            Comma-separated column names to validate, or None.

        Returns
        -------
        str or None
            The validated value, or None if empty.

        Raises
        ------
        ValueError
            If any column name is empty when multiple columns are specified.
        """
        if v is None or not v.strip():
            return None
        columns = [col.strip() for col in v.split(",")]
        for col in columns:
            if not col:
                raise ValueError("Column name cannot be empty")
        return v

    def get_source_columns_list(self) -> list[str] | None:
        """
        Parse source_columns into a list.

        Returns
        -------
        list of str or None
            List of column names, or None if source_columns is not set.
        """
        if self.source_columns:
            return [col.strip() for col in self.source_columns.split(",")]
        return None

    @model_validator(mode="after")
    def validate_backoff_range(self) -> "Settings":
        """
        Validate that backoff_base <= backoff_max.

        Returns
        -------
        Settings
            The validated settings instance.

        Raises
        ------
        ValueError
            If kafka_retry_backoff_base is greater than kafka_retry_backoff_max.
        """
        if self.kafka_retry_backoff_base > self.kafka_retry_backoff_max:
            raise ValueError(
                f"kafka_retry_backoff_base ({self.kafka_retry_backoff_base}) must be "
                f"<= kafka_retry_backoff_max ({self.kafka_retry_backoff_max})"
            )
        return self
