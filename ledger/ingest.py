import csv
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import io
import json
import sqlite3
from typing import Any
import uuid

from ledger.auth import AuthContext, utc_now_iso
from ledger.config import Settings
from ledger.db import write_tx
from ledger.money import (
    CURRENCY_EXPONENTS,
    MoneyValidationError,
    normalize_currency,
    parse_amount_minor,
)
from ledger.schemas import BulkIngestResponse, BulkRowResult

DIRECT_TX_TYPES = {"deposit", "withdrawal", "fee", "transfer_in", "transfer_out"}
INFLOW_TYPES = {"deposit", "transfer_in"}
OUTFLOW_TYPES = {"withdrawal", "transfer_out"}


@dataclass(frozen=True)
class ValidatedMovement:
    external_id: str | None
    client_ref: str
    tx_type: str
    currency: str
    amount_minor: int
    signed_amount_minor: int
    occurred_at: str
    payload_hash: str
    counterparty_ref: str | None
    notes: str | None


def parse_occurred_at(raw: Any, now_utc: datetime | None = None) -> str:
    """Parse ISO-8601 date/datetime, convert to canonical UTC string, reject future dates."""
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("occurred_at must be a non-empty ISO-8601 string")

    text = raw.strip()
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        try:
            dt = datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=timezone.utc)
        except ValueError as exc:
            raise ValueError(f"invalid occurred_at date: {raw!r}") from exc
    else:
        iso_text = text[:-1] + "+00:00" if text.endswith("Z") else text
        try:
            dt = datetime.fromisoformat(iso_text)
        except ValueError as exc:
            raise ValueError(f"invalid occurred_at timestamp: {raw!r}") from exc
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        else:
            dt = dt.astimezone(timezone.utc)

    ref_now = now_utc or datetime.now(timezone.utc)
    if dt > ref_now:
        raise ValueError("occurred_at cannot be in the future")

    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def normalize_tx_type(raw_type: Any, raw_direction: Any = None) -> str:
    if not isinstance(raw_type, str) or not raw_type.strip():
        raise ValueError("tx_type must be a non-empty string")
    tx_type = raw_type.strip().lower()
    if tx_type == "transfer":
        if not isinstance(raw_direction, str):
            raise ValueError("transfer requires direction ('in' or 'out')")
        direction = raw_direction.strip().lower()
        if direction not in ("in", "out"):
            raise ValueError("transfer direction must be 'in' or 'out'")
        return f"transfer_{direction}"
    if tx_type not in DIRECT_TX_TYPES:
        raise ValueError(
            f"unsupported tx_type {raw_type!r}; expected one of {sorted(DIRECT_TX_TYPES | {'transfer'})}"
        )
    return tx_type


def signed_minor_for(tx_type: str, amount_minor: int) -> int:
    return amount_minor if tx_type in INFLOW_TYPES else -amount_minor


def compute_payload_hash(
    client_ref: str,
    tx_type: str,
    amount_minor: int,
    currency: str,
    occurred_at: str,
) -> str:
    canonical = f"{client_ref}|{tx_type}|{amount_minor}|{currency}|{occurred_at}"
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def validate_movement_dict(
    row: Any,
    *,
    require_external_id: bool = True,
    now_utc: datetime | None = None,
) -> ValidatedMovement:
    if not isinstance(row, dict):
        raise ValueError("row must be an object")

    external_id: str | None = None
    raw_ext = row.get("external_id")
    if raw_ext is not None and str(raw_ext).strip() != "":
        if not isinstance(raw_ext, str) and not isinstance(raw_ext, int):
            raise ValueError("external_id must be a string")
        external_id = str(raw_ext).strip()
        if len(external_id) > 128:
            raise ValueError("external_id exceeds 128 characters")
    elif require_external_id:
        raise ValueError("external_id is required")

    raw_client = row.get("client_ref")
    if not isinstance(raw_client, str) or not raw_client.strip():
        raise ValueError("client_ref is required and must be a non-empty string")
    client_ref = raw_client.strip()
    if len(client_ref) > 128:
        raise ValueError("client_ref exceeds 128 characters")

    tx_type = normalize_tx_type(row.get("tx_type"), row.get("direction"))

    try:
        currency = normalize_currency(row.get("currency"))
        amount_minor = parse_amount_minor(row.get("amount"), currency)
    except MoneyValidationError as exc:
        raise ValueError(str(exc)) from exc

    occurred_at = parse_occurred_at(row.get("occurred_at"), now_utc=now_utc)

    counterparty_ref = row.get("counterparty_ref")
    if counterparty_ref is not None:
        counterparty_ref = str(counterparty_ref).strip() or None
        if counterparty_ref and len(counterparty_ref) > 128:
            raise ValueError("counterparty_ref exceeds 128 characters")

    notes = row.get("notes")
    if notes is not None:
        notes = str(notes).strip() or None
        if notes and len(notes) > 500:
            raise ValueError("notes exceeds 500 characters")

    return ValidatedMovement(
        external_id=external_id,
        client_ref=client_ref,
        tx_type=tx_type,
        currency=currency,
        amount_minor=amount_minor,
        signed_amount_minor=signed_minor_for(tx_type, amount_minor),
        occurred_at=occurred_at,
        payload_hash=compute_payload_hash(
            client_ref, tx_type, amount_minor, currency, occurred_at
        ),
        counterparty_ref=counterparty_ref,
        notes=notes,
    )


def apply_monthly_rollup_delta(
    conn: sqlite3.Connection,
    *,
    tenant_id: str,
    client_ref: str,
    occurred_at: str,
    currency: str,
    tx_type: str,
    amount_minor: int,
    is_reversal: bool = False,
) -> None:
    """Atomically update materialized monthly_rollups in the active write transaction."""
    month = occurred_at[:7]  # YYYY-MM UTC
    sign = -1 if is_reversal else 1

    inflow_delta = sign * amount_minor if tx_type in INFLOW_TYPES else 0
    outflow_delta = sign * amount_minor if tx_type in OUTFLOW_TYPES else 0
    fee_delta = sign * amount_minor if tx_type == "fee" else 0
    net_delta = inflow_delta - outflow_delta - fee_delta

    conn.execute(
        """
        INSERT INTO monthly_rollups (
            tenant_id, client_ref, month, currency,
            inflows_minor, outflows_minor, fees_minor, net_change_minor, tx_count
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
        ON CONFLICT (tenant_id, client_ref, month, currency) DO UPDATE SET
            inflows_minor = monthly_rollups.inflows_minor + excluded.inflows_minor,
            outflows_minor = monthly_rollups.outflows_minor + excluded.outflows_minor,
            fees_minor = monthly_rollups.fees_minor + excluded.fees_minor,
            net_change_minor = monthly_rollups.net_change_minor + excluded.net_change_minor,
            tx_count = monthly_rollups.tx_count + 1
        """,
        (
            tenant_id,
            client_ref,
            month,
            currency,
            inflow_delta,
            outflow_delta,
            fee_delta,
            net_delta,
        ),
    )


def _is_large_amount(amount_minor: int, currency: str, settings: Settings) -> bool:
    exponent = CURRENCY_EXPONENTS[currency]
    scale_div = 10 ** (2 - exponent) if exponent <= 2 else 1
    threshold = max(1, settings.large_amount_minor_threshold // scale_div)
    return amount_minor >= threshold


def ingest_bulk(
    db_path: str,
    auth: AuthContext,
    source: str,
    rows: list[Any],
    settings: Settings,
) -> BulkIngestResponse:
    if len(rows) > settings.max_bulk_rows:
        raise ValueError(f"batch exceeds max_bulk_rows ({settings.max_bulk_rows})")

    batch_id = f"batch_{uuid.uuid4().hex[:12]}"
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    results: list[BulkRowResult] = []
    accepted = 0
    duplicates = 0
    rejected = 0

    seen_in_batch: dict[str, tuple[str, str]] = {}

    with write_tx(db_path) as conn:
        conn.execute(
            """
            INSERT INTO ingestion_batches (
                id, tenant_id, source, total_rows,
                accepted_count, duplicate_count, rejected_count,
                created_by, created_at
            ) VALUES (?, ?, ?, ?, 0, 0, 0, ?, ?)
            """,
            (batch_id, auth.tenant_id, source, len(rows), auth.actor_id, now_iso),
        )

        for idx, raw_row in enumerate(rows):
            ext_hint = (
                str(raw_row.get("external_id")).strip()
                if isinstance(raw_row, dict) and raw_row.get("external_id") is not None
                else None
            )
            try:
                mv = validate_movement_dict(raw_row, require_external_id=True, now_utc=now_dt)
            except ValueError as exc:
                rejected += 1
                results.append(
                    BulkRowResult(
                        row_index=idx,
                        external_id=ext_hint,
                        status="rejected",
                        error=str(exc),
                    )
                )
                continue

            assert mv.external_id is not None

            if mv.external_id in seen_in_batch:
                prev_hash, prev_entry_id = seen_in_batch[mv.external_id]
                if prev_hash == mv.payload_hash:
                    duplicates += 1
                    results.append(
                        BulkRowResult(
                            row_index=idx,
                            external_id=mv.external_id,
                            status="duplicate",
                            entry_id=prev_entry_id,
                        )
                    )
                else:
                    rejected += 1
                    results.append(
                        BulkRowResult(
                            row_index=idx,
                            external_id=mv.external_id,
                            status="rejected",
                            error="idempotency conflict: duplicate external_id with different payload in batch",
                        )
                    )
                continue

            existing = conn.execute(
                """
                SELECT id, payload_hash
                FROM ledger_entries
                WHERE tenant_id = ? AND external_id = ?
                """,
                (auth.tenant_id, mv.external_id),
            ).fetchone()

            if existing is not None:
                if existing["payload_hash"] == mv.payload_hash:
                    duplicates += 1
                    seen_in_batch[mv.external_id] = (mv.payload_hash, existing["id"])
                    results.append(
                        BulkRowResult(
                            row_index=idx,
                            external_id=mv.external_id,
                            status="duplicate",
                            entry_id=existing["id"],
                        )
                    )
                else:
                    rejected += 1
                    results.append(
                        BulkRowResult(
                            row_index=idx,
                            external_id=mv.external_id,
                            status="rejected",
                            error="idempotency conflict: external_id already exists with different payload",
                        )
                    )
                continue

            flags: list[str] = []
            if _is_large_amount(mv.amount_minor, mv.currency, settings):
                flags.append("LARGE_AMOUNT")

            near_dup = conn.execute(
                """
                SELECT 1 FROM ledger_entries
                WHERE tenant_id = ? AND client_ref = ? AND tx_type = ?
                  AND currency = ? AND amount_minor = ? AND occurred_at = ?
                LIMIT 1
                """,
                (
                    auth.tenant_id,
                    mv.client_ref,
                    mv.tx_type,
                    mv.currency,
                    mv.amount_minor,
                    mv.occurred_at,
                ),
            ).fetchone()
            if near_dup is not None:
                flags.append("POTENTIAL_DUPLICATE")

            conn.execute(
                """
                INSERT OR IGNORE INTO clients (tenant_id, client_ref, created_at)
                VALUES (?, ?, ?)
                """,
                (auth.tenant_id, mv.client_ref, now_iso),
            )

            entry_id = str(uuid.uuid4())
            conn.execute(
                """
                INSERT INTO ledger_entries (
                    id, tenant_id, client_ref, external_id, payload_hash,
                    entry_kind, tx_type, currency, amount_minor, signed_amount_minor,
                    occurred_at, recorded_at, batch_id, counterparty_ref, notes,
                    flags_json, created_by
                ) VALUES (?, ?, ?, ?, ?, 'transaction', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    entry_id,
                    auth.tenant_id,
                    mv.client_ref,
                    mv.external_id,
                    mv.payload_hash,
                    mv.tx_type,
                    mv.currency,
                    mv.amount_minor,
                    mv.signed_amount_minor,
                    mv.occurred_at,
                    now_iso,
                    batch_id,
                    mv.counterparty_ref,
                    mv.notes,
                    json.dumps(flags),
                    auth.actor_id,
                ),
            )

            apply_monthly_rollup_delta(
                conn,
                tenant_id=auth.tenant_id,
                client_ref=mv.client_ref,
                occurred_at=mv.occurred_at,
                currency=mv.currency,
                tx_type=mv.tx_type,
                amount_minor=mv.amount_minor,
                is_reversal=False,
            )

            conn.execute(
                """
                INSERT INTO audit_logs (
                    id, tenant_id, actor_id, actor_role, action,
                    resource_type, resource_id, client_ref, after_json, created_at
                ) VALUES (?, ?, ?, ?, 'entry.ingested', 'ledger_entry', ?, ?, ?, ?)
                """,
                (
                    str(uuid.uuid4()),
                    auth.tenant_id,
                    auth.actor_id,
                    auth.role,
                    entry_id,
                    mv.client_ref,
                    json.dumps(
                        {
                            "external_id": mv.external_id,
                            "tx_type": mv.tx_type,
                            "amount_minor": mv.amount_minor,
                            "currency": mv.currency,
                            "occurred_at": mv.occurred_at,
                            "flags": flags,
                            "batch_id": batch_id,
                        }
                    ),
                    now_iso,
                ),
            )

            seen_in_batch[mv.external_id] = (mv.payload_hash, entry_id)
            accepted += 1
            results.append(
                BulkRowResult(
                    row_index=idx,
                    external_id=mv.external_id,
                    status="accepted",
                    entry_id=entry_id,
                    flags=flags,
                )
            )

        conn.execute(
            """
            UPDATE ingestion_batches
            SET accepted_count = ?, duplicate_count = ?, rejected_count = ?
            WHERE id = ?
            """,
            (accepted, duplicates, rejected, batch_id),
        )
        conn.execute(
            """
            INSERT INTO audit_logs (
                id, tenant_id, actor_id, actor_role, action,
                resource_type, resource_id, after_json, created_at
            ) VALUES (?, ?, ?, ?, 'batch.ingested', 'ingestion_batch', ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                auth.tenant_id,
                auth.actor_id,
                auth.role,
                batch_id,
                json.dumps(
                    {
                        "source": source,
                        "total_rows": len(rows),
                        "accepted_count": accepted,
                        "duplicate_count": duplicates,
                        "rejected_count": rejected,
                    }
                ),
                now_iso,
            ),
        )
    return BulkIngestResponse(
        batch_id=batch_id,
        source=source,
        total_rows=len(rows),
        accepted_count=accepted,
        duplicate_count=duplicates,
        rejected_count=rejected,
        results=results,
    )


def parse_csv_rows(csv_text: str) -> list[dict[str, Any]]:
    reader = csv.DictReader(io.StringIO(csv_text))
    if not reader.fieldnames:
        raise ValueError("CSV file is missing a header row")
    return [dict(row) for row in reader]
