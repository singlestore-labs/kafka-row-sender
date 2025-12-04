"""Entry point for kafka-row-sender."""

import logging
import sys

from pydantic import ValidationError

from kafka_row_sender.config import Settings
from kafka_row_sender.coordinator import Coordinator


def format_validation_errors(error: ValidationError) -> str:
    """Format Pydantic validation errors for human-readable output."""
    lines = ["Configuration errors:"]
    for err in error.errors():
        field = ".".join(str(loc) for loc in err["loc"])
        msg = err["msg"]
        env_var = f"KAFKA_ROW_SENDER_{field.upper()}"
        lines.append(f"  - {field}: {msg} (set via {env_var})")
    return "\n".join(lines)


def main() -> None:
    """
    Run the kafka-row-sender application.

    Configures logging, loads settings from environment variables,
    and starts the coordinator to manage worker threads.

    Raises
    ------
    SystemExit
        With exit code 1 if a fatal error occurs.
    """
    # Configure logging
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[logging.StreamHandler(sys.stdout)],
    )
    logger = logging.getLogger("kafka_row_sender")

    try:
        # Load and validate configuration
        settings = Settings()
        logger.info(f"Starting kafka-row-sender for table: {settings.source_table}")

        # Run coordinator
        coordinator = Coordinator(settings)
        coordinator.run()

    except ValidationError as e:
        # Print clean error message without traceback for config errors
        print(format_validation_errors(e), file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        logger.exception(f"Fatal error: {e}")
        sys.exit(1)


if __name__ == "__main__":
    main()
