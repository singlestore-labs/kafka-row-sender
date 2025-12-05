"""Entry point for kafka-row-sender."""

import argparse
import logging
import sys

from pydantic import ValidationError

from kafka_row_sender.config import InitSettings, Settings
from kafka_row_sender.coordinator import Coordinator
from kafka_row_sender.db import InitStatus, get_init_sql, init_tables


def format_validation_errors(error: ValidationError) -> str:
    """Format Pydantic validation errors for human-readable output."""
    lines = ["Configuration errors:"]
    for err in error.errors():
        field = ".".join(str(loc) for loc in err["loc"])
        msg = err["msg"]
        env_var = f"KAFKA_ROW_SENDER_{field.upper()}"
        lines.append(f"  - {field}: {msg} (set via {env_var})")
    return "\n".join(lines)


def cmd_run(args: argparse.Namespace) -> int:
    """
    Run the kafka-row-sender service.

    Parameters
    ----------
    args : argparse.Namespace
        Parsed command-line arguments.

    Returns
    -------
    int
        Exit code (0 for success, 1 for error).
    """
    logger = logging.getLogger("kafka_row_sender")

    try:
        settings = Settings()
        logger.info(f"Starting kafka-row-sender for table: {settings.source_table}")

        coordinator = Coordinator(settings)
        coordinator.run()
        return 0

    except ValidationError as e:
        print(format_validation_errors(e), file=sys.stderr)
        return 1
    except Exception as e:
        logger.exception(f"Fatal error: {e}")
        return 1


def cmd_init_sql(args: argparse.Namespace) -> int:
    """
    Display the SQL used to initialize the database tables.

    Parameters
    ----------
    args : argparse.Namespace
        Parsed command-line arguments.

    Returns
    -------
    int
        Exit code (0 for success).
    """
    watermark_table = args.watermark_table
    outbox_table = args.outbox_table

    sql = get_init_sql(watermark_table, outbox_table)
    print(sql)
    return 0


def cmd_init(args: argparse.Namespace) -> int:
    """
    Initialize the database tables.

    Parameters
    ----------
    args : argparse.Namespace
        Parsed command-line arguments.

    Returns
    -------
    int
        Exit code (0 for success, 1 for error).
    """
    logger = logging.getLogger("kafka_row_sender")

    try:
        settings = InitSettings()
        logger.info(f"Initializing tables in database: {settings.db_name}")

        result = init_tables(settings)

        if result.all_existed:
            print(
                f"Tables '{settings.watermark_table}' and '{settings.outbox_table}' "
                "already exist. Nothing to do."
            )
        else:
            messages = []
            if result.watermark_status == InitStatus.CREATED:
                messages.append(f"Created table '{settings.watermark_table}'")
            if result.outbox_status == InitStatus.CREATED:
                messages.append(f"Created table '{settings.outbox_table}'")
            print("\n".join(messages))
            print("Database initialization complete.")

        return 0

    except ValidationError as e:
        print(format_validation_errors(e), file=sys.stderr)
        return 1
    except RuntimeError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 1
    except Exception as e:
        logger.exception(f"Fatal error: {e}")
        return 1


def create_parser() -> argparse.ArgumentParser:
    """
    Create the argument parser for the CLI.

    Returns
    -------
    argparse.ArgumentParser
        Configured argument parser with subcommands.
    """
    parser = argparse.ArgumentParser(
        prog="kafka-row-sender",
        description="Transactional outbox pattern for sending database rows to Kafka",
    )
    subparsers = parser.add_subparsers(dest="command")

    # 'run' subcommand (default behavior)
    run_parser = subparsers.add_parser(
        "run",
        help="Run the kafka-row-sender service (default)",
    )
    run_parser.set_defaults(func=cmd_run)

    # 'init' subcommand
    init_parser = subparsers.add_parser(
        "init",
        help="Initialize the database tables",
    )
    init_parser.set_defaults(func=cmd_init)

    # 'init-sql' subcommand
    init_sql_parser = subparsers.add_parser(
        "init-sql",
        help="Display the SQL used to initialize the database tables",
    )
    init_sql_parser.add_argument(
        "--watermark-table",
        default="kafka_row_sender_watermark",
        help="Name for the watermark table (default: kafka_row_sender_watermark)",
    )
    init_sql_parser.add_argument(
        "--outbox-table",
        default="kafka_row_sender_outbox",
        help="Name for the outbox table (default: kafka_row_sender_outbox)",
    )
    init_sql_parser.set_defaults(func=cmd_init_sql)

    # 'help' subcommand
    def cmd_help(args: argparse.Namespace) -> int:
        parser.print_help()
        return 0

    help_parser = subparsers.add_parser(
        "help",
        help="Show this help message",
    )
    help_parser.set_defaults(func=cmd_help)

    return parser


def main() -> None:
    """
    Run the kafka-row-sender application.

    Configures logging, parses command-line arguments, and dispatches
    to the appropriate subcommand handler.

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

    parser = create_parser()
    args = parser.parse_args()

    # Default to 'run' if no subcommand specified
    if args.command is None:
        args.func = cmd_run

    exit_code = args.func(args)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
