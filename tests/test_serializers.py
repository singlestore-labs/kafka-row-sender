"""Unit tests for serializers.py - RowEncoder and RowSerializer classes."""

import json
from datetime import date, datetime
from decimal import Decimal
from typing import Any

import pytest

from kafka_row_sender.serializers import RowEncoder, RowSerializer


class TestRowEncoder:
    """Tests for the RowEncoder class."""

    def test_encode_datetime(self) -> None:
        """Test encoding datetime objects to ISO format."""
        dt = datetime(2024, 1, 15, 10, 30, 45)
        result = json.dumps({"dt": dt}, cls=RowEncoder)
        assert result == '{"dt": "2024-01-15T10:30:45"}'

    def test_encode_datetime_with_microseconds(self) -> None:
        """Test encoding datetime with microseconds."""
        dt = datetime(2024, 1, 15, 10, 30, 45, 123456)
        result = json.dumps({"dt": dt}, cls=RowEncoder)
        assert result == '{"dt": "2024-01-15T10:30:45.123456"}'

    def test_encode_date(self) -> None:
        """Test encoding date objects to ISO format."""
        d = date(2024, 1, 15)
        result = json.dumps({"date": d}, cls=RowEncoder)
        assert result == '{"date": "2024-01-15"}'

    def test_encode_decimal(self) -> None:
        """Test encoding Decimal objects to string."""
        dec = Decimal("123.456")
        result = json.dumps({"amount": dec}, cls=RowEncoder)
        assert result == '{"amount": "123.456"}'

    def test_encode_decimal_large_value(self) -> None:
        """Test encoding large Decimal values."""
        dec = Decimal("9999999999999999.99999999")
        result = json.dumps({"amount": dec}, cls=RowEncoder)
        assert result == '{"amount": "9999999999999999.99999999"}'

    def test_encode_bytes_utf8(self) -> None:
        """Test encoding UTF-8 bytes to string."""
        b = b"hello world"
        result = json.dumps({"data": b}, cls=RowEncoder)
        assert result == '{"data": "hello world"}'

    def test_encode_bytes_with_unicode(self) -> None:
        """Test encoding bytes with unicode characters."""
        b = "café".encode()
        result = json.dumps({"data": b}, cls=RowEncoder)
        parsed = json.loads(result)
        assert parsed["data"] == "café"

    def test_encode_bytes_invalid_utf8(self) -> None:
        """Test encoding invalid UTF-8 bytes uses replacement character."""
        b = b"\xff\xfe"
        result = json.dumps({"data": b}, cls=RowEncoder)
        parsed = json.loads(result)
        assert "\ufffd" in parsed["data"]

    def test_encode_standard_types(self) -> None:
        """Test that standard JSON types are encoded normally."""
        data = {
            "string": "hello",
            "int": 42,
            "float": 3.14,
            "bool": True,
            "null": None,
            "list": [1, 2, 3],
            "dict": {"nested": "value"},
        }
        result = json.dumps(data, cls=RowEncoder)
        parsed = json.loads(result)
        assert parsed == data

    def test_encode_unsupported_type_raises_error(self) -> None:
        """Test that unsupported types raise TypeError."""

        class CustomClass:
            pass

        with pytest.raises(TypeError):
            json.dumps({"obj": CustomClass()}, cls=RowEncoder)

    def test_encode_mixed_types(self) -> None:
        """Test encoding a dict with multiple custom types."""
        data = {
            "timestamp": datetime(2024, 1, 15, 10, 30, 0),
            "date": date(2024, 1, 15),
            "amount": Decimal("99.99"),
            "raw": b"binary data",
            "name": "test",
            "count": 42,
        }
        result = json.dumps(data, cls=RowEncoder)
        parsed = json.loads(result)

        assert parsed["timestamp"] == "2024-01-15T10:30:00"
        assert parsed["date"] == "2024-01-15"
        assert parsed["amount"] == "99.99"
        assert parsed["raw"] == "binary data"
        assert parsed["name"] == "test"
        assert parsed["count"] == 42


class TestRowSerializer:
    """Tests for the RowSerializer class."""

    def test_serialize_simple_row(self) -> None:
        """Test serializing a simple row dictionary."""
        row = {"id": 1, "name": "test", "value": 42.5}
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed == row

    def test_serialize_empty_row(self) -> None:
        """Test serializing an empty row dictionary."""
        row: dict[str, Any] = {}
        result = RowSerializer.serialize(row)
        assert result == "{}"

    def test_serialize_with_datetime(self) -> None:
        """Test serializing a row with datetime value."""
        row = {"id": 1, "created_at": datetime(2024, 1, 15, 10, 30, 0)}
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed["id"] == 1
        assert parsed["created_at"] == "2024-01-15T10:30:00"

    def test_serialize_with_date(self) -> None:
        """Test serializing a row with date value."""
        row = {"id": 1, "birth_date": date(1990, 5, 20)}
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed["id"] == 1
        assert parsed["birth_date"] == "1990-05-20"

    def test_serialize_with_decimal(self) -> None:
        """Test serializing a row with Decimal value."""
        row = {"id": 1, "price": Decimal("19.99"), "quantity": Decimal("100")}
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed["id"] == 1
        assert parsed["price"] == "19.99"
        assert parsed["quantity"] == "100"

    def test_serialize_with_bytes(self) -> None:
        """Test serializing a row with bytes value."""
        row = {"id": 1, "blob": b"binary content"}
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed["id"] == 1
        assert parsed["blob"] == "binary content"

    def test_serialize_returns_string(self) -> None:
        """Test that serialize returns a string."""
        row = {"id": 1}
        result = RowSerializer.serialize(row)
        assert isinstance(result, str)

    def test_serialize_is_valid_json(self) -> None:
        """Test that serialized output is valid JSON."""
        row = {
            "id": 1,
            "datetime": datetime(2024, 1, 15),
            "decimal": Decimal("123.45"),
        }
        result = RowSerializer.serialize(row)
        # Should not raise
        parsed = json.loads(result)
        assert "id" in parsed

    def test_serialize_nested_structures(self) -> None:
        """Test serializing rows with nested structures."""
        row = {
            "id": 1,
            "metadata": {"key": "value", "count": 5},
            "tags": ["a", "b", "c"],
        }
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed["metadata"] == {"key": "value", "count": 5}
        assert parsed["tags"] == ["a", "b", "c"]

    def test_serialize_null_values(self) -> None:
        """Test serializing rows with None/null values."""
        row = {"id": 1, "optional_field": None, "another": "present"}
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed["optional_field"] is None
        assert parsed["another"] == "present"

    def test_serialize_unicode_strings(self) -> None:
        """Test serializing rows with unicode strings."""
        row = {"id": 1, "name": "测试", "emoji": "🎉"}
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)
        assert parsed["name"] == "测试"
        assert parsed["emoji"] == "🎉"

    def test_serialize_complex_row(self) -> None:
        """Test serializing a complex realistic database row."""
        row = {
            "id": 12345,
            "user_id": "user_abc123",
            "created_at": datetime(2024, 6, 15, 14, 30, 45, 123456),
            "modified_at": datetime(2024, 6, 16, 10, 0, 0),
            "birth_date": date(1990, 3, 25),
            "balance": Decimal("1234567.89"),
            "discount_rate": Decimal("0.15"),
            "name": "John Doe",
            "email": "john@example.com",
            "is_active": True,
            "settings": {"theme": "dark", "notifications": True},
            "tags": ["premium", "verified"],
            "notes": None,
            "binary_data": b"some binary",
        }
        result = RowSerializer.serialize(row)
        parsed = json.loads(result)

        assert parsed["id"] == 12345
        assert parsed["user_id"] == "user_abc123"
        assert parsed["created_at"] == "2024-06-15T14:30:45.123456"
        assert parsed["modified_at"] == "2024-06-16T10:00:00"
        assert parsed["birth_date"] == "1990-03-25"
        assert parsed["balance"] == "1234567.89"
        assert parsed["discount_rate"] == "0.15"
        assert parsed["name"] == "John Doe"
        assert parsed["email"] == "john@example.com"
        assert parsed["is_active"] is True
        assert parsed["settings"] == {"theme": "dark", "notifications": True}
        assert parsed["tags"] == ["premium", "verified"]
        assert parsed["notes"] is None
        assert parsed["binary_data"] == "some binary"
