from typing import Any, Literal
from pydantic import BaseModel, Field


class TenantCreateRequest(BaseModel):
    name: str = Field(min_length=1, max_length=120)


class ApiKeyCreateRequest(BaseModel):
    actor_id: str = Field(min_length=1, max_length=100)
    role: Literal["admin", "advisor", "analyst", "support"]


class BulkIngestRequest(BaseModel):
    source: str = Field(default="api", min_length=1, max_length=100)
    rows: list[Any] = Field(min_length=1)


class BulkRowResult(BaseModel):
    row_index: int
    external_id: str | None = None
    status: Literal["accepted", "duplicate", "rejected"]
    entry_id: str | None = None
    flags: list[str] = Field(default_factory=list)
    error: str | None = None


class BulkIngestResponse(BaseModel):
    batch_id: str
    source: str
    total_rows: int
    accepted_count: int
    duplicate_count: int
    rejected_count: int
    results: list[BulkRowResult]


class ReversalRequest(BaseModel):
    reason: str = Field(min_length=3, max_length=500)
    occurred_at: str | None = None


class CorrectionRequest(BaseModel):
    reason: str = Field(min_length=3, max_length=500)
    tx_type: str | None = None
    direction: str | None = None
    amount: str | int | float
    currency: str
    occurred_at: str
    counterparty_ref: str | None = None
    notes: str | None = None
