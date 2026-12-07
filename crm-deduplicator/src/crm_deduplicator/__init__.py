"""CRM Deduplicator package."""

from crm_deduplicator.exceptions import (
    DataPersistenceError,
    PipelineError,
    SchemaValidationError,
)
from crm_deduplicator.models import DeduplicationStats
from crm_deduplicator.processor import CRMRecordDeduplicator
from crm_deduplicator.repository import RecordRepository

__all__ = [
    "CRMRecordDeduplicator",
    "DataPersistenceError",
    "DeduplicationStats",
    "PipelineError",
    "RecordRepository",
    "SchemaValidationError",
]
