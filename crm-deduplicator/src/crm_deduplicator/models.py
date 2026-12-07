"""Immutable domain models and audit structures."""

from dataclasses import dataclass


@dataclass(frozen=True)
class DeduplicationStats:
    """Immutable audit metrics returned after processing a batch."""

    total_rows: int
    valid_rows: int
    duplicates_removed: int
    quarantined_rows: int
