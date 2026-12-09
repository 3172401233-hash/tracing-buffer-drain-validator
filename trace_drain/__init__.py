"""Trace buffer drain coordinator and invariant validator.

The package is intentionally standard-library only.  It models a rolling
agent update where two generations may observe overlapping trace fragments,
then enforces trace-atomic sampling and exactly-once commit ledgers.
"""

from .budgets import BudgetExceeded, MemoryAccountant, MemoryBudget
from .coordinator import DrainCoordinator, IngestResult
from .models import (
    AckEvent,
    BatchStatus,
    DrainReport,
    Span,
    SpanStatus,
    TraceBatch,
    TraceCommittedReport,
)
from .sampling import SamplingManager, SamplingPolicy
from .validator import DrainValidator, ValidationResult

__version__ = "1.0.0"

__all__ = [
    "BudgetExceeded",
    "DrainCoordinator",
    "DrainReport",
    "DrainValidator",
    "IngestResult",
    "MemoryAccountant",
    "MemoryBudget",
    "AckEvent",
    "BatchStatus",
    "SamplingManager",
    "SamplingPolicy",
    "Span",
    "SpanStatus",
    "TraceBatch",
    "TraceCommittedReport",
    "ValidationResult",
    "__version__",
]
