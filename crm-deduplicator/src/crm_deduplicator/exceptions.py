"""Custom exception hierarchy for the CRM cleansing pipeline."""


class PipelineError(Exception):
    """Base exception for all data cleansing pipeline errors."""


class SchemaValidationError(PipelineError):
    """Raised when incoming data lacks required columns or expected schema."""


class DataPersistenceError(PipelineError):
    """Raised when persisting deduplicated records to the target repository fails."""
