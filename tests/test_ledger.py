from concurrent.futures import ThreadPoolExecutor
import csv
import io
import sqlite3
from fastapi.testclient import TestClient
import pytest

from ledger.config import Settings
from ledger.db import connect
from ledger.main import create_app


@pytest.fixture()
def client(tmp_path):
    db_file = str(tmp_path / "test_ledger.db")
    settings = Settings(
        database_path=db_file,
        bootstrap_token="test-boot",
        large_amount_minor_threshold=100_000_00,  # $100,000.00
        rate_limit_per_minute=1000,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        yield tc, db_file


def _create_firm(tc: TestClient, name: str) -> dict[str, str]:
    resp = tc.post(
        "/tenants",
        json={"name": name},
        headers={"X-Bootstrap-Token": "test-boot"},
    )
    assert resp.status_code == 201, resp.text
    data = resp.json()
    return {k["role"]: k["api_key"] for k in data["api_keys"]}


def test_partial_bulk_ingestion_and_money_precision(client):
    tc, _ = client
    keys = _create_firm(tc, "Northbridge Advisory")

    resp = tc.post(
        "/transactions/bulk",
        headers={"X-API-Key": keys["advisor"]},
        json={
            "source": "custodian-1",
            "rows": [
                {
                    "external_id": "tx-1",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "0.10",
                    "currency": "USD",
                    "occurred_at": "2026-01-10T10:00:00Z",
                    "notes": "initial deposit",
                },
                {
                    "external_id": "tx-2",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "0.20",
                    "currency": "USD",
                    "occurred_at": "2026-01-11T10:00:00Z",
                },
                {
                    "external_id": "tx-bad-neg",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "-50.00",
                    "currency": "USD",
                    "occurred_at": "2026-01-12T10:00:00Z",
                },
                {
                    "external_id": "tx-bad-curr",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "10.00",
                    "currency": "XYZ",
                    "occurred_at": "2026-01-12T10:00:00Z",
                },
                {
                    "external_id": "tx-bad-scale",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "10.999",
                    "currency": "USD",
                    "occurred_at": "2026-01-12T10:00:00Z",
                },
                {
                    "external_id": "tx-bad-future",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "10.00",
                    "currency": "USD",
                    "occurred_at": "2099-01-01T00:00:00Z",
                },
                {
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "10.00",
                    "currency": "USD",
                    "occurred_at": "2026-01-12T10:00:00Z",
                },
                {
                    "external_id": "tx-jpy",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "5000",
                    "currency": "JPY",
                    "occurred_at": "2026-01-12",
                },
                {
                    "external_id": "tx-large",
                    "client_ref": "C-100",
                    "tx_type": "deposit",
                    "amount": "150000.00",
                    "currency": "USD",
                    "occurred_at": "2026-01-15T12:00:00Z",
                },
            ],
        },
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert body["total_rows"] == 9
    assert body["accepted_count"] == 4
    assert body["duplicate_count"] == 0
    assert body["rejected_count"] == 5

    large_row = [r for r in body["results"] if r["external_id"] == "tx-large"][0]
    assert "LARGE_AMOUNT" in large_row["flags"]

    bal = tc.get(
        "/clients/C-100/balance",
        headers={"X-API-Key": keys["analyst"]},
    )
    assert bal.status_code == 200
    balances = {b["currency"]: b["balance"] for b in bal.json()["balances"]}
    assert balances == {"JPY": "5000", "USD": "150000.30"}


def test_idempotency_duplicate_and_conflict_and_near_duplicate(client):
    tc, _ = client
    keys = _create_firm(tc, "Oakridge Capital")

    payload = {
        "source": "retry-file",
        "rows": [
            {
                "external_id": "ext-1",
                "client_ref": "C-1",
                "tx_type": "deposit",
                "amount": "250.00",
                "currency": "USD",
                "occurred_at": "2026-02-01T09:00:00Z",
            }
        ],
    }
    first = tc.post("/transactions/bulk", headers={"X-API-Key": keys["advisor"]}, json=payload)
    assert first.json()["accepted_count"] == 1

    # Re-sending identical file marks duplicate and does not change balance
    second = tc.post("/transactions/bulk", headers={"X-API-Key": keys["advisor"]}, json=payload)
    assert second.json()["accepted_count"] == 0
    assert second.json()["duplicate_count"] == 1

    # Re-using external_id with different amount is rejected as conflict
    conflict = tc.post(
        "/transactions/bulk",
        headers={"X-API-Key": keys["advisor"]},
        json={
            "source": "tampered",
            "rows": [
                {
                    "external_id": "ext-1",
                    "client_ref": "C-1",
                    "tx_type": "deposit",
                    "amount": "999.00",
                    "currency": "USD",
                    "occurred_at": "2026-02-01T09:00:00Z",
                }
            ],
        },
    )
    assert conflict.json()["rejected_count"] == 1
    assert "conflict" in conflict.json()["results"][0]["error"].lower()

    # Different external_id with identical client/type/amount/currency/timestamp gets flagged
    near_dup = tc.post(
        "/transactions/bulk",
        headers={"X-API-Key": keys["advisor"]},
        json={
            "source": "second-export",
            "rows": [
                {
                    "external_id": "ext-2",
                    "client_ref": "C-1",
                    "tx_type": "deposit",
                    "amount": "250.00",
                    "currency": "USD",
                    "occurred_at": "2026-02-01T09:00:00Z",
                }
            ],
        },
    )
    assert near_dup.json()["accepted_count"] == 1
    assert "POTENTIAL_DUPLICATE" in near_dup.json()["results"][0]["flags"]


def test_csv_bulk_upload_and_export(client):
    tc, _ = client
    keys = _create_firm(tc, "CSV Advisory")
    csv_data = (
        "external_id,client_ref,tx_type,direction,amount,currency,occurred_at,notes\n"
        "csv-1,C-9,deposit,,1000.00,USD,2026-01-05,wire in\n"
        "csv-2,C-9,transfer,out,200.00,USD,2026-01-06,rebalance\n"
        "csv-bad,C-9,fee,,-5.00,USD,2026-01-07,bad fee\n"
    )
    resp = tc.post(
        "/transactions/bulk-csv",
        headers={"X-API-Key": keys["advisor"]},
        files={"file": ("feed.csv", csv_data.encode("utf-8"), "text/csv")},
    )
    assert resp.status_code == 200, resp.text
    assert resp.json()["accepted_count"] == 2
    assert resp.json()["rejected_count"] == 1

    exp = tc.get("/clients/C-9/export", headers={"X-API-Key": keys["analyst"]})
    assert exp.status_code == 200
    rows = list(csv.DictReader(io.StringIO(exp.text)))
    assert len(rows) == 2
    assert rows[0]["signed_amount"] == "1000.00"
    assert rows[1]["signed_amount"] == "-200.00"


def test_quarter_end_as_of_balance_and_monthly_rollups(client):
    tc, _ = client
    keys = _create_firm(tc, "Quarter End Firm")
    tc.post(
        "/transactions/bulk",
        headers={"X-API-Key": keys["advisor"]},
        json={
            "source": "q1-q2",
            "rows": [
                {
                    "external_id": "q1-dep",
                    "client_ref": "C-Q",
                    "tx_type": "deposit",
                    "amount": "1000.00",
                    "currency": "USD",
                    "occurred_at": "2026-01-15T12:00:00Z",
                },
                {
                    "external_id": "q1-fee",
                    "client_ref": "C-Q",
                    "tx_type": "fee",
                    "amount": "25.50",
                    "currency": "USD",
                    "occurred_at": "2026-03-31T23:00:00Z",
                },
                {
                    "external_id": "q2-wd",
                    "client_ref": "C-Q",
                    "tx_type": "withdrawal",
                    "amount": "400.00",
                    "currency": "USD",
                    "occurred_at": "2026-04-01T00:05:00Z",
                },
            ],
        },
    )

    q1 = tc.get(
        "/clients/C-Q/balance?as_of=2026-03-31",
        headers={"X-API-Key": keys["advisor"]},
    )
    assert q1.status_code == 200
    assert q1.json()["balances"][0]["balance"] == "974.50"

    now_bal = tc.get("/clients/C-Q/balance", headers={"X-API-Key": keys["advisor"]})
    assert now_bal.json()["balances"][0]["balance"] == "574.50"

    summary = tc.get(
        "/clients/C-Q/summary/monthly",
        headers={"X-API-Key": keys["analyst"]},
    )
    assert summary.status_code == 200
    months = {m["month"]: m for m in summary.json()["months"]}
    assert months["2026-01"]["inflows"] == "1000.00"
    assert months["2026-03"]["fees"] == "25.50"
    assert months["2026-04"]["outflows"] == "400.00"
    assert months["2026-04"]["net_change"] == "-400.00"


def test_immutability_reversals_corrections_and_audit_trail(client):
    tc, db_file = client
    keys = _create_firm(tc, "Audit Firm")

    ingest = tc.post(
        "/transactions/bulk",
        headers={"X-API-Key": keys["advisor"]},
        json={
            "source": "entry",
            "rows": [
                {
                    "external_id": "wrong-1",
                    "client_ref": "C-FIX",
                    "tx_type": "deposit",
                    "amount": "100.00",
                    "currency": "USD",
                    "occurred_at": "2026-02-10T10:00:00Z",
                },
                {
                    "external_id": "rev-me",
                    "client_ref": "C-FIX",
                    "tx_type": "fee",
                    "amount": "15.00",
                    "currency": "USD",
                    "occurred_at": "2026-02-11T10:00:00Z",
                },
            ],
        },
    ).json()

    wrong_id = ingest["results"][0]["entry_id"]
    fee_id = ingest["results"][1]["entry_id"]

    # Reverse the fee
    rev_resp = tc.post(
        f"/entries/{fee_id}/reverse",
        headers={"X-API-Key": keys["advisor"]},
        json={"reason": "Fee waived by partner", "occurred_at": "2026-02-11T10:00:00Z"},
    )
    assert rev_resp.status_code == 200, rev_resp.text
    assert rev_resp.json()["signed_amount"] == "15.00"

    # Double reversal is blocked
    double_rev = tc.post(
        f"/entries/{fee_id}/reverse",
        headers={"X-API-Key": keys["advisor"]},
        json={"reason": "Duplicate reversal attempt"},
    )
    assert double_rev.status_code == 409

    # Correct the deposit from 100.00 -> 150.00
    corr_resp = tc.post(
        f"/entries/{wrong_id}/correct",
        headers={"X-API-Key": keys["advisor"]},
        json={
            "reason": "Custodian typo correction",
            "amount": "150.00",
            "currency": "USD",
            "occurred_at": "2026-02-10T10:00:00Z",
        },
    )
    assert corr_resp.status_code == 200, corr_resp.text

    bal = tc.get(
        "/clients/C-FIX/balance?as_of=2026-03-31",
        headers={"X-API-Key": keys["advisor"]},
    )
    assert bal.json()["balances"][0]["balance"] == "150.00"

    # Monthly rollup reconciles cleanly (fee reversed -> 0, deposit corrected -> 150.00)
    summary = tc.get(
        "/clients/C-FIX/summary/monthly",
        headers={"X-API-Key": keys["analyst"]},
    ).json()
    feb = summary["months"][0]
    assert feb["inflows"] == "150.00"
    assert feb["fees"] == "0.00"
    assert feb["net_change"] == "150.00"

    # Audit trail has ingestion, reversal, and correction
    audits = tc.get(
        "/audit-logs?client_ref=C-FIX",
        headers={"X-API-Key": keys["analyst"]},
    ).json()
    actions = {log["action"] for log in audits["logs"]}
    assert {"entry.ingested", "entry.reversed", "entry.corrected"}.issubset(actions)

    # DB triggers block UPDATE and DELETE directly on ledger_entries and audit_logs
    conn = connect(db_file)
    try:
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute("UPDATE ledger_entries SET amount_minor = 1 WHERE id = ?", (wrong_id,))
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute("DELETE FROM ledger_entries WHERE id = ?", (wrong_id,))
        with pytest.raises(sqlite3.DatabaseError, match="append-only"):
            conn.execute("DELETE FROM audit_logs")
    finally:
        conn.close()


def test_tenant_isolation_and_rbac_support_redaction(client):
    tc, _ = client
    firm_a = _create_firm(tc, "Firm Alpha")
    firm_b = _create_firm(tc, "Firm Beta")

    ingest_a = tc.post(
        "/transactions/bulk",
        headers={"X-API-Key": firm_a["advisor"]},
        json={
            "source": "alpha",
            "rows": [
                {
                    "external_id": "a-1",
                    "client_ref": "SHARED-REF-1",
                    "tx_type": "deposit",
                    "amount": "500.00",
                    "currency": "USD",
                    "occurred_at": "2026-01-20T10:00:00Z",
                    "counterparty_ref": "SECRET-BANK-999",
                    "notes": "confidential VIP note",
                }
            ],
        },
    ).json()
    entry_a = ingest_a["results"][0]["entry_id"]

    # Firm B cannot see Firm A's client or reverse Firm A's entry
    assert (
        tc.get("/clients/SHARED-REF-1/balance", headers={"X-API-Key": firm_b["admin"]}).status_code
        == 404
    )
    assert (
        tc.get("/clients/SHARED-REF-1/entries", headers={"X-API-Key": firm_b["admin"]}).status_code
        == 404
    )
    assert (
        tc.post(
            f"/entries/{entry_a}/reverse",
            headers={"X-API-Key": firm_b["admin"]},
            json={"reason": "cross-tenant attack"},
        ).status_code
        == 404
    )

    # Analyst is read-only
    assert (
        tc.post(
            "/transactions/bulk",
            headers={"X-API-Key": firm_a["analyst"]},
            json={
                "source": "x",
                "rows": [
                    {
                        "external_id": "ro-1",
                        "client_ref": "SHARED-REF-1",
                        "tx_type": "deposit",
                        "amount": "10.00",
                        "currency": "USD",
                        "occurred_at": "2026-01-20T10:00:00Z",
                    }
                ],
            },
        ).status_code
        == 403
    )
    assert (
        tc.post(
            f"/entries/{entry_a}/reverse",
            headers={"X-API-Key": firm_a["analyst"]},
            json={"reason": "analyst cannot mutate"},
        ).status_code
        == 403
    )

    # Support gets minimal redacted lookup and cannot access audit logs or exports
    sup = tc.get("/support/clients/SHARED-REF-1", headers={"X-API-Key": firm_a["support"]})
    assert sup.status_code == 200
    sup_json = sup.json()
    assert sup_json["balances"] == [{"currency": "USD", "balance": "500.00"}]
    activity_item = sup_json["recent_activity"][0]
    assert "notes" not in activity_item
    assert "counterparty_ref" not in activity_item
    assert "created_by" not in activity_item
    assert "external_id" not in activity_item

    assert tc.get("/audit-logs", headers={"X-API-Key": firm_a["support"]}).status_code == 403
    assert (
        tc.get("/clients/SHARED-REF-1/export", headers={"X-API-Key": firm_a["support"]}).status_code
        == 403
    )
    assert (
        tc.get(
            "/clients/SHARED-REF-1/summary/monthly",
            headers={"X-API-Key": firm_a["support"]},
        ).status_code
        == 403
    )

    sup_entries = tc.get(
        "/clients/SHARED-REF-1/entries",
        headers={"X-API-Key": firm_a["support"]},
    )
    assert sup_entries.status_code == 200
    assert sup_entries.json()["redacted"] is True
    assert "notes" not in sup_entries.json()["entries"][0]


def test_concurrent_ingestion_and_concurrent_reversals(client):
    tc, _ = client
    keys = _create_firm(tc, "Concurrency Firm")

    batch_payload = {
        "source": "concurrent",
        "rows": [
            {
                "external_id": f"c-tx-{i}",
                "client_ref": "C-CONC",
                "tx_type": "deposit",
                "amount": "10.00",
                "currency": "USD",
                "occurred_at": "2026-01-10T10:00:00Z",
            }
            for i in range(10)
        ],
    }

    def _post_batch(_):
        return tc.post(
            "/transactions/bulk",
            headers={"X-API-Key": keys["advisor"]},
            json=batch_payload,
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        responses = list(pool.map(_post_batch, range(6)))

    assert all(r.status_code == 200 for r in responses)
    total_accepted = sum(r.json()["accepted_count"] for r in responses)
    assert total_accepted == 10

    bal = tc.get("/clients/C-CONC/balance", headers={"X-API-Key": keys["advisor"]}).json()
    assert bal["balances"][0]["balance"] == "100.00"

    entries = tc.get("/clients/C-CONC/entries", headers={"X-API-Key": keys["advisor"]}).json()
    target_id = entries["entries"][0]["id"]

    def _reverse(_):
        return tc.post(
            f"/entries/{target_id}/reverse",
            headers={"X-API-Key": keys["advisor"]},
            json={"reason": "concurrent reversal race"},
        )

    with ThreadPoolExecutor(max_workers=5) as pool:
        rev_responses = list(pool.map(_reverse, range(5)))

    statuses = sorted(r.status_code for r in rev_responses)
    assert statuses == [200, 409, 409, 409, 409]

    bal_after = tc.get("/clients/C-CONC/balance", headers={"X-API-Key": keys["advisor"]}).json()
    assert bal_after["balances"][0]["balance"] == "90.00"


def test_per_tenant_rate_limiting(tmp_path):
    settings = Settings(
        database_path=str(tmp_path / "rl.db"),
        bootstrap_token="test-boot",
        rate_limit_per_minute=3,
    )
    app = create_app(settings)
    with TestClient(app) as tc:
        firm_a = _create_firm(tc, "RL Firm A")
        firm_b = _create_firm(tc, "RL Firm B")

        for _ in range(3):
            r = tc.get("/audit-logs", headers={"X-API-Key": firm_a["analyst"]})
            assert r.status_code == 200

        blocked = tc.get("/audit-logs", headers={"X-API-Key": firm_a["analyst"]})
        assert blocked.status_code == 429

        # Firm B's quota is isolated from Firm A
        ok_b = tc.get("/audit-logs", headers={"X-API-Key": firm_b["analyst"]})
        assert ok_b.status_code == 200
