"""Ingestion layer: HTTP fetcher, Playwright browser runner, and mechanical cleansing."""

from app.ingest.cleanse import (
    ContractResult,
    ValidationResult,
    apply_cleanse,
    evaluate_contract,
    evaluate_validation,
)

__all__ = [
    "ContractResult",
    "ValidationResult",
    "apply_cleanse",
    "evaluate_contract",
    "evaluate_validation",
]
