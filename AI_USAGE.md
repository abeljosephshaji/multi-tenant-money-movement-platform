# AI Usage Log

- **Tools Used:** Antigravity AI coding assistant (Google Gemini 4 Hydrogen) for architecture design, incremental implementation, test generation, and verification.
- **Key Prompts:**
  - Design and implement a multi-tenant advisory ledger backend in Python/FastAPI/SQLite solving partial-success bulk ingestion, duplicate prevention, quarter-end as-of balances, immutable history/reversals, compliance audit logging, fast monthly rollups, and least-privilege support lookup.
  - Write concurrency, immutability, tenant-isolation, and precision tests in `pytest`.
- **What Was Verified, Corrected, or Rejected:**
  - **Rejected outer Pydantic list validation on bulk rows:** FastAPI validating `list[TransactionRow]` up front would reject the entire batch with HTTP 422 on a single bad row; changed to `list[Any]` with per-row validation inside `ingest_bulk` so good rows commit while bad rows return structured errors.
  - **Corrected historical correction reversal timestamps:** Initially, `correct_entry` defaulted the offsetting reversal's `occurred_at` to `now`, which would double-count corrected entries in `as_of` quarter-end queries; updated `correct_entry` to anchor the internal reversal to `target["occurred_at"]` while preserving `recorded_at` for bitemporal audits.
  - **Tightened support role redaction:** Removed compliance flag indicators from `GET /support/clients/{client_ref}` so Tier-1 support does not see internal suspicious-activity flags alongside account balances.
  - **Verified all behavior via `pytest`:** Ran tests against a real file-backed WAL SQLite database including `ThreadPoolExecutor` concurrency races and direct SQL `UPDATE`/`DELETE` immutability trigger checks.
