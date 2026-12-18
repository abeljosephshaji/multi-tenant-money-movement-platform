from datetime import datetime, timezone
import json
import re
import sqlite3
import uuid

from ledger.auth import AuthContext, utc_now_iso
from ledger.db import read_conn, write_tx
from ledger.ingest import (
    apply_monthly_rollup_delta,
    compute_payload_hash,
    parse_occurred_at,
    validate_movement_dict,
)
from ledger.money import format_minor
from ledger.schemas import CorrectionRequest, ReversalRequest

MONTH_RE = re.compile(r"^\d{4}-(0[1-9]|1[0-2])$")


class NotFoundError(Exception):
    pass


class ConflictError(Exception):
    pass


def parse_as_of_cutoff(raw: str | None) -> str:
    """Parse an as_of cutoff; date-only YYYY-MM-DD is inclusive through end of that UTC day."""
    if raw is None or not raw.strip():
        return utc_now_iso()
    text = raw.strip()
    if len(text) == 10 and text[4] == "-" and text[7] == "-":
        try:
            dt = datetime.strptime(text, "%Y-%m-%d").replace(
                hour=23, minute=59, second=59, microsecond=999999, tzinfo=timezone.utc
            )
            return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
        except ValueError as exc:
            raise ValueError(f"invalid as_of date: {raw!r}") from exc

    iso_text = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(iso_text)
    except ValueError as exc:
        raise ValueError(f"invalid as_of timestamp: {raw!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def _serialize_entry(row: sqlite3.Row) -> dict:
    currency = row["currency"]
    return {
        "id": row["id"],
        "client_ref": row["client_ref"],
        "external_id": row["external_id"],
        "entry_kind": row["entry_kind"],
        "tx_type": row["tx_type"],
        "currency": currency,
        "amount": format_minor(row["amount_minor"], currency),
        "amount_minor": row["amount_minor"],
        "signed_amount": format_minor(row["signed_amount_minor"], currency),
        "signed_amount_minor": row["signed_amount_minor"],
        "occurred_at": row["occurred_at"],
        "recorded_at": row["recorded_at"],
        "batch_id": row["batch_id"],
        "reverses_entry_id": row["reverses_entry_id"],
        "corrects_entry_id": row["corrects_entry_id"],
        "reason": row["reason"],
        "counterparty_ref": row["counterparty_ref"],
        "notes": row["notes"],
        "flags": json.loads(row["flags_json"]),
        "created_by": row["created_by"],
    }


def _insert_reversal_in_tx(
    conn: sqlite3.Connection,
    *,
    auth: AuthContext,
    target: sqlite3.Row,
    reason: str,
    occurred_at_raw: str | None,
    now_dt: datetime,
    now_iso: str,
) -> dict:
    if target["entry_kind"] == "reversal":
        raise ConflictError("cannot reverse a reversal entry")

    existing_rev = conn.execute(
        """
        SELECT id FROM ledger_entries
        WHERE tenant_id = ? AND reverses_entry_id = ?
        """,
        (auth.tenant_id, target["id"]),
    ).fetchone()
    if existing_rev is not None:
        raise ConflictError(f"entry {target['id']} has already been reversed")

    if occurred_at_raw is not None:
        rev_occurred_at = parse_occurred_at(occurred_at_raw, now_utc=now_dt)
        if rev_occurred_at < target["occurred_at"]:
            raise ValueError("reversal occurred_at cannot precede the original entry")
    else:
        rev_occurred_at = now_iso

    rev_id = str(uuid.uuid4())
    rev_signed = -target["signed_amount_minor"]
    payload_hash = compute_payload_hash(
        target["client_ref"],
        target["tx_type"],
        target["amount_minor"],
        target["currency"],
        rev_occurred_at,
    )

    conn.execute(
        """
        INSERT INTO ledger_entries (
            id, tenant_id, client_ref, external_id, payload_hash,
            entry_kind, tx_type, currency, amount_minor, signed_amount_minor,
            occurred_at, recorded_at, reverses_entry_id, reason,
            flags_json, created_by
        ) VALUES (?, ?, ?, NULL, ?, 'reversal', ?, ?, ?, ?, ?, ?, ?, ?, '[]', ?)
        """,
        (
            rev_id,
            auth.tenant_id,
            target["client_ref"],
            payload_hash,
            target["tx_type"],
            target["currency"],
            target["amount_minor"],
            rev_signed,
            rev_occurred_at,
            now_iso,
            target["id"],
            reason.strip(),
            auth.actor_id,
        ),
    )

    apply_monthly_rollup_delta(
        conn,
        tenant_id=auth.tenant_id,
        client_ref=target["client_ref"],
        occurred_at=rev_occurred_at,
        currency=target["currency"],
        tx_type=target["tx_type"],
        amount_minor=target["amount_minor"],
        is_reversal=True,
    )

    row = conn.execute(
        "SELECT * FROM ledger_entries WHERE id = ?", (rev_id,)
    ).fetchone()
    return _serialize_entry(row)


def reverse_entry(
    db_path: str, auth: AuthContext, entry_id: str, req: ReversalRequest
) -> dict:
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    with write_tx(db_path) as conn:
        target = conn.execute(
            "SELECT * FROM ledger_entries WHERE id = ? AND tenant_id = ?",
            (entry_id, auth.tenant_id),
        ).fetchone()
        if target is None:
            raise NotFoundError("entry not found")

        reversal = _insert_reversal_in_tx(
            conn,
            auth=auth,
            target=target,
            reason=req.reason,
            occurred_at_raw=req.occurred_at,
            now_dt=now_dt,
            now_iso=now_iso,
        )

        conn.execute(
            """
            INSERT INTO audit_logs (
                id, tenant_id, actor_id, actor_role, action,
                resource_type, resource_id, client_ref,
                before_json, after_json, reason, created_at
            ) VALUES (?, ?, ?, ?, 'entry.reversed', 'ledger_entry', ?, ?, ?, ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                auth.tenant_id,
                auth.actor_id,
                auth.role,
                target["id"],
                target["client_ref"],
                json.dumps(_serialize_entry(target)),
                json.dumps(reversal),
                req.reason.strip(),
                now_iso,
            ),
        )

    return reversal


def correct_entry(
    db_path: str, auth: AuthContext, entry_id: str, req: CorrectionRequest
) -> dict:
    now_dt = datetime.now(timezone.utc)
    now_iso = now_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")

    with write_tx(db_path) as conn:
        target = conn.execute(
            "SELECT * FROM ledger_entries WHERE id = ? AND tenant_id = ?",
            (entry_id, auth.tenant_id),
        ).fetchone()
        if target is None:
            raise NotFoundError("entry not found")

        replacement_mv = validate_movement_dict(
            {
                "client_ref": target["client_ref"],
                "tx_type": req.tx_type or target["tx_type"],
                "direction": req.direction,
                "amount": req.amount,
                "currency": req.currency,
                "occurred_at": req.occurred_at,
                "counterparty_ref": req.counterparty_ref,
                "notes": req.notes,
            },
            require_external_id=False,
            now_utc=now_dt,
        )

        reversal = _insert_reversal_in_tx(
            conn,
            auth=auth,
            target=target,
            reason=f"Correction reversal: {req.reason.strip()}",
            occurred_at_raw=target["occurred_at"],
            now_dt=now_dt,
            now_iso=now_iso,
        )

        corr_id = str(uuid.uuid4())
        conn.execute(
            """
            INSERT INTO ledger_entries (
                id, tenant_id, client_ref, external_id, payload_hash,
                entry_kind, tx_type, currency, amount_minor, signed_amount_minor,
                occurred_at, recorded_at, corrects_entry_id, reason,
                counterparty_ref, notes, flags_json, created_by
            ) VALUES (?, ?, ?, NULL, ?, 'correction', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '[]', ?)
            """,
            (
                corr_id,
                auth.tenant_id,
                replacement_mv.client_ref,
                replacement_mv.payload_hash,
                replacement_mv.tx_type,
                replacement_mv.currency,
                replacement_mv.amount_minor,
                replacement_mv.signed_amount_minor,
                replacement_mv.occurred_at,
                now_iso,
                target["id"],
                req.reason.strip(),
                replacement_mv.counterparty_ref,
                replacement_mv.notes,
                auth.actor_id,
            ),
        )

        apply_monthly_rollup_delta(
            conn,
            tenant_id=auth.tenant_id,
            client_ref=replacement_mv.client_ref,
            occurred_at=replacement_mv.occurred_at,
            currency=replacement_mv.currency,
            tx_type=replacement_mv.tx_type,
            amount_minor=replacement_mv.amount_minor,
            is_reversal=False,
        )

        corr_row = conn.execute(
            "SELECT * FROM ledger_entries WHERE id = ?", (corr_id,)
        ).fetchone()
        replacement = _serialize_entry(corr_row)

        conn.execute(
            """
            INSERT INTO audit_logs (
                id, tenant_id, actor_id, actor_role, action,
                resource_type, resource_id, client_ref,
                before_json, after_json, reason, created_at
            ) VALUES (?, ?, ?, ?, 'entry.corrected', 'ledger_entry', ?, ?, ?, ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                auth.tenant_id,
                auth.actor_id,
                auth.role,
                target["id"],
                target["client_ref"],
                json.dumps(_serialize_entry(target)),
                json.dumps({"reversal": reversal, "replacement": replacement}),
                req.reason.strip(),
                now_iso,
            ),
        )

    return {"reversal": reversal, "replacement": replacement}


def get_client_balance(
    db_path: str,
    auth: AuthContext,
    client_ref: str,
    as_of: str | None = None,
    recorded_as_of: str | None = None,
) -> dict:
    cutoff = parse_as_of_cutoff(as_of)
    rec_cutoff = parse_as_of_cutoff(recorded_as_of) if recorded_as_of else None

    with read_conn(db_path) as conn:
        exists = conn.execute(
            "SELECT 1 FROM clients WHERE tenant_id = ? AND client_ref = ?",
            (auth.tenant_id, client_ref),
        ).fetchone()
        if exists is None:
            raise NotFoundError("client not found")

        if rec_cutoff is not None:
            rows = conn.execute(
                """
                SELECT currency,
                       COALESCE(SUM(signed_amount_minor), 0) AS balance_minor,
                       COUNT(*) AS entry_count
                FROM ledger_entries
                WHERE tenant_id = ? AND client_ref = ?
                  AND occurred_at <= ? AND recorded_at <= ?
                GROUP BY currency
                ORDER BY currency
                """,
                (auth.tenant_id, client_ref, cutoff, rec_cutoff),
            ).fetchall()
        else:
            rows = conn.execute(
                """
                SELECT currency,
                       COALESCE(SUM(signed_amount_minor), 0) AS balance_minor,
                       COUNT(*) AS entry_count
                FROM ledger_entries
                WHERE tenant_id = ? AND client_ref = ? AND occurred_at <= ?
                GROUP BY currency
                ORDER BY currency
                """,
                (auth.tenant_id, client_ref, cutoff),
            ).fetchall()

    balances = [
        {
            "currency": r["currency"],
            "balance": format_minor(r["balance_minor"], r["currency"]),
            "balance_minor": r["balance_minor"],
            "entry_count": r["entry_count"],
        }
        for r in rows
    ]
    return {
        "client_ref": client_ref,
        "as_of": cutoff,
        "recorded_as_of": rec_cutoff,
        "balances": balances,
    }


def get_monthly_summary(
    db_path: str,
    auth: AuthContext,
    client_ref: str,
    from_month: str | None = None,
    to_month: str | None = None,
) -> dict:
    if from_month and not MONTH_RE.match(from_month):
        raise ValueError("from_month must be in YYYY-MM format")
    if to_month and not MONTH_RE.match(to_month):
        raise ValueError("to_month must be in YYYY-MM format")

    with read_conn(db_path) as conn:
        exists = conn.execute(
            "SELECT 1 FROM clients WHERE tenant_id = ? AND client_ref = ?",
            (auth.tenant_id, client_ref),
        ).fetchone()
        if exists is None:
            raise NotFoundError("client not found")

        clauses = ["tenant_id = ?", "client_ref = ?"]
        params: list[str] = [auth.tenant_id, client_ref]
        if from_month:
            clauses.append("month >= ?")
            params.append(from_month)
        if to_month:
            clauses.append("month <= ?")
            params.append(to_month)

        sql = f"""
            SELECT month, currency, inflows_minor, outflows_minor,
                   fees_minor, net_change_minor, tx_count
            FROM monthly_rollups
            WHERE {' AND '.join(clauses)}
            ORDER BY month ASC, currency ASC
        """
        rows = conn.execute(sql, params).fetchall()

    months = []
    for r in rows:
        cur = r["currency"]
        months.append(
            {
                "month": r["month"],
                "currency": cur,
                "inflows": format_minor(r["inflows_minor"], cur),
                "inflows_minor": r["inflows_minor"],
                "outflows": format_minor(r["outflows_minor"], cur),
                "outflows_minor": r["outflows_minor"],
                "fees": format_minor(r["fees_minor"], cur),
                "fees_minor": r["fees_minor"],
                "net_change": format_minor(r["net_change_minor"], cur),
                "net_change_minor": r["net_change_minor"],
                "tx_count": r["tx_count"],
            }
        )

    return {"client_ref": client_ref, "months": months}
