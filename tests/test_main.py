"""Unit tests for __main__.py - CLI entry point."""

import argparse
from unittest.mock import MagicMock, patch

import pytest

from kafka_row_sender.__main__ import (
    cmd_init,
    cmd_run,
    create_parser,
    format_validation_errors,
)
from kafka_row_sender.db import InitResult, InitStatus


class TestCreateParser:
    """Tests for the create_parser function."""

    def test_parser_has_subcommands(self) -> None:
        """Test that parser has run and init subcommands."""
        parser = create_parser()
        # Check that subparsers exist
        assert parser._subparsers is not None

    def test_run_subcommand(self) -> None:
        """Test parsing 'run' subcommand."""
        parser = create_parser()
        args = parser.parse_args(["run"])
        assert args.command == "run"
        assert args.func == cmd_run

    def test_init_subcommand(self) -> None:
        """Test parsing 'init' subcommand."""
        parser = create_parser()
        args = parser.parse_args(["init"])
        assert args.command == "init"
        assert args.func == cmd_init

    def test_no_subcommand_defaults_to_none(self) -> None:
        """Test that no subcommand results in command=None."""
        parser = create_parser()
        args = parser.parse_args([])
        assert args.command is None


class TestFormatValidationErrors:
    """Tests for the format_validation_errors function."""

    def test_formats_single_error(self) -> None:
        """Test formatting a single validation error."""
        from pydantic import ValidationError

        # Create a validation error directly
        error = ValidationError.from_exception_data(
            "Settings",
            [{"type": "missing", "loc": ("kafka_topic",), "msg": "Field required", "input": {}}],
        )

        result = format_validation_errors(error)
        assert "Configuration errors:" in result
        assert "kafka_topic" in result
        assert "KAFKA_ROW_SENDER_KAFKA_TOPIC" in result


class TestCmdInit:
    """Tests for the cmd_init function."""

    @patch("kafka_row_sender.__main__.init_tables")
    @patch("kafka_row_sender.__main__.InitSettings")
    def test_returns_0_on_success_tables_created(
        self,
        mock_settings_class: MagicMock,
        mock_init_tables: MagicMock,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Test cmd_init returns 0 when tables are created successfully."""
        mock_settings = MagicMock()
        mock_settings.db_name = "test_db"
        mock_settings.watermark_table = "test_watermark"
        mock_settings.outbox_table = "test_outbox"
        mock_settings_class.return_value = mock_settings

        mock_init_tables.return_value = InitResult(
            watermark_status=InitStatus.CREATED,
            outbox_status=InitStatus.CREATED,
        )

        args = argparse.Namespace()
        result = cmd_init(args)

        assert result == 0
        captured = capsys.readouterr()
        assert "Created table" in captured.out
        assert "Database initialization complete" in captured.out

    @patch("kafka_row_sender.__main__.init_tables")
    @patch("kafka_row_sender.__main__.InitSettings")
    def test_returns_0_when_tables_exist(
        self,
        mock_settings_class: MagicMock,
        mock_init_tables: MagicMock,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Test cmd_init returns 0 when tables already exist."""
        mock_settings = MagicMock()
        mock_settings.db_name = "test_db"
        mock_settings.watermark_table = "test_watermark"
        mock_settings.outbox_table = "test_outbox"
        mock_settings_class.return_value = mock_settings

        mock_init_tables.return_value = InitResult(
            watermark_status=InitStatus.ALREADY_EXISTS,
            outbox_status=InitStatus.ALREADY_EXISTS,
        )

        args = argparse.Namespace()
        result = cmd_init(args)

        assert result == 0
        captured = capsys.readouterr()
        assert "already exist" in captured.out
        assert "Nothing to do" in captured.out

    @patch("kafka_row_sender.__main__.InitSettings")
    def test_returns_1_on_validation_error(
        self, mock_settings_class: MagicMock, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Test cmd_init returns 1 on validation error."""
        from pydantic import ValidationError

        mock_settings_class.side_effect = ValidationError.from_exception_data(
            "InitSettings",
            [{"type": "missing", "loc": ("db_user",), "msg": "Field required", "input": {}}],
        )

        args = argparse.Namespace()
        result = cmd_init(args)

        assert result == 1
        captured = capsys.readouterr()
        assert "Configuration errors:" in captured.err

    @patch("kafka_row_sender.__main__.init_tables")
    @patch("kafka_row_sender.__main__.InitSettings")
    def test_returns_1_on_runtime_error(
        self,
        mock_settings_class: MagicMock,
        mock_init_tables: MagicMock,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Test cmd_init returns 1 on runtime error."""
        mock_settings = MagicMock()
        mock_settings.db_name = "test_db"
        mock_settings_class.return_value = mock_settings
        mock_init_tables.side_effect = RuntimeError("Cannot connect to database")

        args = argparse.Namespace()
        result = cmd_init(args)

        assert result == 1
        captured = capsys.readouterr()
        assert "Error:" in captured.err
        assert "Cannot connect to database" in captured.err


class TestCmdRun:
    """Tests for the cmd_run function."""

    @patch("kafka_row_sender.__main__.Coordinator")
    @patch("kafka_row_sender.__main__.Settings")
    def test_returns_0_on_success(
        self, mock_settings_class: MagicMock, mock_coordinator_class: MagicMock
    ) -> None:
        """Test cmd_run returns 0 when coordinator completes."""
        mock_settings = MagicMock()
        mock_settings.source_table = "test_table"
        mock_settings_class.return_value = mock_settings
        mock_coordinator = MagicMock()
        mock_coordinator_class.return_value = mock_coordinator

        args = argparse.Namespace()
        result = cmd_run(args)

        assert result == 0
        mock_coordinator.run.assert_called_once()

    @patch("kafka_row_sender.__main__.Settings")
    def test_returns_1_on_validation_error(
        self, mock_settings_class: MagicMock, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Test cmd_run returns 1 on validation error."""
        from pydantic import ValidationError

        mock_settings_class.side_effect = ValidationError.from_exception_data(
            "Settings",
            [{"type": "missing", "loc": ("source_table",), "msg": "Field required", "input": {}}],
        )

        args = argparse.Namespace()
        result = cmd_run(args)

        assert result == 1
        captured = capsys.readouterr()
        assert "Configuration errors:" in captured.err

    @patch("kafka_row_sender.__main__.Coordinator")
    @patch("kafka_row_sender.__main__.Settings")
    def test_returns_1_on_exception(
        self, mock_settings_class: MagicMock, mock_coordinator_class: MagicMock
    ) -> None:
        """Test cmd_run returns 1 on unexpected exception."""
        mock_settings = MagicMock()
        mock_settings.source_table = "test_table"
        mock_settings_class.return_value = mock_settings
        mock_coordinator_class.return_value.run.side_effect = Exception("Unexpected error")

        args = argparse.Namespace()
        result = cmd_run(args)

        assert result == 1
