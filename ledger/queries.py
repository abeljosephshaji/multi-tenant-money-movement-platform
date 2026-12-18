import csv
import io
import json
from typing import Iterator

from ledger.auth import AuthContext
from ledger.db import read_conn
from ledger.ledger_ops import NotFoundError, _serialize_entry
from ledger.money import format_minor


def _redact_entry_for_support(entry: dict) -> dict:
    """Minimal projection for support role: omits notes, actor IDs, counterparties, and raw flags."""
    return {
        "entry_ref": entry["id"][:8],
        "entry_kind": entry["entry_kind"],
        "tx_type": entry["tx_type"],
        "currency": entry["currency"],
        "signed_amount": entry["signed_amount"],
        "occurred_at": entry["occurred_at"],
    }


def list_client_entries(
    db_path: str,
    auth: AuthContext,
    client_ref: str,
    *,
    flagged_only: bool = False,
    limit: int = 100,
    offset: int = 0,
) -> dict:
    limit = max(1, min(limit, 500))
    offset = max(0, offset)

    with read_conn(db_path) as conn:
        exists = conn.execute(
            "SELECT 1 FROM clients WHERE tenant_id = ? AND client_ref = ?",
            (auth.tenant_id, client_ref),
        ).fetchone()
        if exists is None:
            raise NotFoundError("client not found")

        extra = "AND flags_json != '[]'" if flagged_only else ""
        rows = conn.execute(
            f"""
            SELECT * FROM ledger_entries
            WHERE tenant_id = ? AND client_ref = ? {extra}
            ORDER BY occurred_at DESC, recorded_at DESC
            LIMIT ? OFFSET ?
            """,
            (auth.tenant_id, client_ref, limit, offset),
        ).fetchall()

    entries = [_serialize_entry(r) for r in rows]
    if auth.role == "support":
        entries = [_redact_entry_for_support(e) for e in entries]

    return {
        "client_ref": client_ref,
        "redacted": auth.role == "support",
        "count": len(entries),
        "entries": entries,
    }


def get_support_client_lookup(
    db_path: str, auth: AuthContext, client_ref: str
) -> dict:
    """Least-privilege client lookup designed for support staff."""
    with read_conn(db_path) as conn:
        exists = conn.execute(
            "SELECT 1 FROM clients WHERE tenant_id = ? AND client_ref = ?",
            (auth.tenant_id, client_ref),
        ).fetchone()
        if exists is None:
            raise NotFoundError("client not found")

        bal_rows = conn.execute(
            """
            SELECT currency, COALESCE(SUM(signed_amount_minor), 0) AS balance_minor
            FROM ledger_entries
            WHERE tenant_id = ? AND client_ref = ?
            GROUP BY currency
            ORDER BY currency
            """,
            (auth.tenant_id, client_ref),
        ).fetchall()

        recent_rows = conn.execute(
            """
            SELECT * FROM ledger_entries
            WHERE tenant_id = ? AND client_ref = ?
            ORDER BY occurred_at DESC, recorded_at DESC
            LIMIT 10
            """,
            (auth.tenant_id, client_ref),
        ).fetchall()

    return {
        "client_ref": client_ref,
        "balances": [
            {
                "currency": r["currency"],
                "balance": format_minor(r["balance_minor"], r["currency"]),
            }
            for r in bal_rows
        ],
        "recent_activity": [
            _redact_entry_for_support(_serialize_entry(r)) for r in recent_rows
        ],
    }


def query_audit_logs(
    db_path: str,
    auth: AuthContext,
    *,
    resource_id: str | None = None,
    client_ref: str | None = None,
    actor_id: str | None = None,
    action: str | None = None,
    limit: int = 100,
    offset: int = 0,
) -> dict:
    limit = max(1, min(limit, 500))
    offset = max(0, offset)

    clauses = ["tenant_id = ?"]
    params: list[object] = [auth.tenant_id]
    if resource_id:
        clauses.append("resource_id = ?")
        params.append(resource_id)
    if client_ref:
        clauses.append("client_ref = ?")
        params.append(client_ref)
    if actor_id:
        clauses.append("actor_id = ?")
        params.append(actor_id)
    if action:
        clauses.append("action = ?")
        params.append(action)

    params.extend([limit, offset])

    with read_conn(db_path) as conn:
        rows = conn.execute(
            f"""
            SELECT * FROM audit_logs
            WHERE {' AND '.join(clauses)}
            ORDER BY created_at DESC
            LIMIT ? OFFSET ?
            """,
            params,
        ).fetchall()

    logs = [
        {
            "id": r["id"],
            "actor_id": r["actor_id"],
            "actor_role": r["actor_role"],
            "action": r["action"],
            "resource_type": r["resource_type"],
            "resource_id": r["resource_id"],
            "client_ref": r["client_ref"],
            "before": json.loads(r["before_json"]) if r["before_json"] else None,
            "after": json.loads(r["after_json"]) if r["after_json"] else None,
            "reason": r["reason"],
            "created_at": r["created_at"],
        }
        for r in rows
    ]
    return {"count": len(logs), "logs": logs}


def export_client_history_csv(
    db_path: str, auth: AuthContext, client_ref: str
) -> Iterator[str]:
    with read_conn(db_path) as conn:
        exists = conn.execute(
            "SELECT 1 FROM clients WHERE tenant_id = ? AND client_ref = ?",
            (auth.tenant_id, client_ref),
        ).fetchone()
        if exists is None:
            raise NotFoundError("client not found")

        rows = conn.execute(
            """
            SELECT * FROM ledger_entries
            WHERE tenant_id = ? AND client_ref = ?
            ORDER BY occurred_at ASC, recorded_at ASC
            """,
            (auth.tenant_id, client_ref),
        ).fetchall()

    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(
        [
            "entry_id",
            "client_ref",
            "external_id",
            "entry_kind",
            "tx_type",
            "currency",
            "amount",
            "signed_amount",
            "occurred_at",
            "recorded_at",
            "reverses_entry_id",
            "corrects_entry_id",
            "reason",
            "flags",
            "created_by",
        ]
    )
    yield buf.getvalue()
    buf.seek(0)
    buf.truncate(0)

    for r in rows:
        entry = _serialize_entry(r)
        writer.writerow(
            [
                entry["id"],
                entry["client_ref"],
                entry["external_id"] or "",
                entry["entry_kind"],
                entry["tx_type"],
                entry["currency"],
                entry["amount"],
                entry["signed_amount"],
                entry["occurred_at"],
                entry["recorded_at"],
                entry["reverses_entry_id"] or "",
                entry["corrects_entry_id"] or "",
                entry["reason"] or "",
                "|".join(entry["flags"]),
                entry["created_by"],
            ]
        )
        yield buf.getvalue()
        buf.seek(0)
        buf.truncate(0)
