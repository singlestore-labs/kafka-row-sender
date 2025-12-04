"""Row serialization for Kafka payloads."""

import json
from datetime import date, datetime
from decimal import Decimal
from typing import Any


class RowEncoder(json.JSONEncoder):
    """
    Custom JSON encoder for database types.

    Handles serialization of datetime, date, Decimal, and bytes types
    that are not natively supported by the standard JSON encoder.
    """

    def default(self, obj: Any) -> Any:
        """
        Encode non-standard types to JSON-serializable values.

        Parameters
        ----------
        obj : Any
            The object to encode.

        Returns
        -------
        Any
            A JSON-serializable representation of the object.

        Raises
        ------
        TypeError
            If the object type is not supported.
        """
        if isinstance(obj, datetime):
            return obj.isoformat()
        if isinstance(obj, date):
            return obj.isoformat()
        if isinstance(obj, Decimal):
            return str(obj)
        if isinstance(obj, bytes):
            return obj.decode("utf-8", errors="replace")
        return super().default(obj)


class RowSerializer:
    """
    Serialize database rows to JSON for Kafka payload.

    Provides static methods for converting database row dictionaries
    to JSON strings suitable for Kafka message payloads.
    """

    @staticmethod
    def serialize(row: dict[str, Any]) -> str:
        """
        Serialize a row dictionary to JSON string.

        Parameters
        ----------
        row : dict
            A dictionary representing a database row with column names as keys.

        Returns
        -------
        str
            JSON string representation of the row.
        """
        return json.dumps(row, cls=RowEncoder)
