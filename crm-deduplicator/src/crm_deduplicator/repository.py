"""Persistence protocols for decoupling business logic from storage backends."""

from typing import Protocol

import polars as pl


class RecordRepository(Protocol):
    """Interface for persisting cleaned CRM records (e.g., PostgreSQL bulk upsert)."""

    def bulk_upsert(self, records: pl.DataFrame) -> int:
        """Persist deduplicated records and return the number of affected rows."""
        ...
