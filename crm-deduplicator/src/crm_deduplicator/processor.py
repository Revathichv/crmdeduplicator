"""Core CRM cleansing, validation, and deduplication engine."""

from __future__ import annotations

import logging
import re

import polars as pl

from crm_deduplicator.exceptions import (
    DataPersistenceError,
    PipelineError,
    SchemaValidationError,
)
from crm_deduplicator.models import DeduplicationStats
from crm_deduplicator.repository import RecordRepository

logger = logging.getLogger(__name__)

EMAIL_REGEX = re.compile(r"^[a-zA-Z0-9_.+-]+@[a-zA-Z0-9-]+\.[a-zA-Z0-9-.]+$")


class CRMRecordDeduplicator:
    """Cleanses, validates, and deduplicates large CRM datasets using Polars."""

    REQUIRED_COLUMNS: frozenset[str] = frozenset(
        {"record_id", "email", "company_name", "updated_at"}
    )

    def __init__(self, repository: RecordRepository) -> None:
        self._repository = repository

    def process_batch(
        self, lazy_df: pl.LazyFrame
    ) -> tuple[DeduplicationStats, pl.DataFrame]:
        """
        Execute end-to-end cleansing and deduplication on a Polars LazyFrame.

        Returns:
            A tuple of (DeduplicationStats, quarantined_records_df).
        """
        self._validate_schema(lazy_df)

        try:
            normalized_lf = self._build_normalization_plan(lazy_df)
            materialized_df = normalized_lf.collect()
        except pl.exceptions.PolarsError as exc:
            logger.exception("Polars execution failure during batch normalization.")
            raise PipelineError(f"Batch transformation failed: {exc}") from exc

        total_rows = materialized_df.height
        if total_rows == 0:
            logger.info("Received empty batch; skipping persistence.")
            return DeduplicationStats(0, 0, 0, 0), materialized_df

        valid_df, quarantined_df = self._partition_valid_records(materialized_df)
        deduped_df = self._deduplicate(valid_df)

        duplicates_removed = valid_df.height - deduped_df.height

        try:
            self._repository.bulk_upsert(deduped_df)
        except Exception as exc:
            logger.exception("Failed to persist %d records.", deduped_df.height)
            raise DataPersistenceError("Database bulk upsert failed.") from exc

        stats = DeduplicationStats(
            total_rows=total_rows,
            valid_rows=deduped_df.height,
            duplicates_removed=duplicates_removed,
            quarantined_rows=quarantined_df.height,
        )
        logger.info("Batch processed successfully: %s", stats)
        return stats, quarantined_df

    def _validate_schema(self, lazy_df: pl.LazyFrame) -> None:
        """Fail fast before execution if required columns are missing."""
        schema_names = set(lazy_df.collect_schema().names())
        missing = self.REQUIRED_COLUMNS - schema_names
        if missing:
            raise SchemaValidationError(
                f"Missing required CRM columns: {sorted(missing)}"
            )

    @staticmethod
    def _build_normalization_plan(lazy_df: pl.LazyFrame) -> pl.LazyFrame:
        """Build a lazy query plan for string standardization."""
        return lazy_df.with_columns(
            [
                pl.col("email")
                .cast(pl.Utf8)
                .str.strip_chars()
                .str.to_lowercase()
                .alias("email"),
                pl.col("company_name")
                .cast(pl.Utf8)
                .str.strip_chars()
                .str.replace_all(r"\s+", " ")
                .alias("company_name"),
            ]
        )

    @staticmethod
    def _partition_valid_records(
        df: pl.DataFrame,
    ) -> tuple[pl.DataFrame, pl.DataFrame]:
        """Separate well-formed records from malformed rows instead of crashing."""
        valid_mask = (
            pl.col("email").is_not_null()
            & pl.col("email").str.contains(EMAIL_REGEX.pattern)
            & pl.col("company_name").is_not_null()
            & (pl.col("company_name").str.len_chars() > 0)
        )
        valid_df = df.filter(valid_mask)
        quarantined_df = df.filter(~valid_mask)
        return valid_df, quarantined_df

    @staticmethod
    def _deduplicate(df: pl.DataFrame) -> pl.DataFrame:
        """Keep the most recently updated record per normalized email."""
        return df.sort("updated_at", descending=True).unique(
            subset=["email"], keep="first", maintain_order=True
        )
