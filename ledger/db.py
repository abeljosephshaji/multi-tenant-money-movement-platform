from contextlib import contextmanager
import sqlite3
from typing import Iterator

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS tenants (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS api_keys (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    key_hash TEXT NOT NULL UNIQUE,
    actor_id TEXT NOT NULL,
    role TEXT NOT NULL CHECK (role IN ('admin', 'advisor', 'analyst', 'support')),
    created_at TEXT NOT NULL,
    revoked_at TEXT
);

CREATE INDEX IF NOT EXISTS idx_api_keys_tenant ON api_keys(tenant_id);

CREATE TABLE IF NOT EXISTS clients (
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    client_ref TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (tenant_id, client_ref)
);

CREATE TABLE IF NOT EXISTS ingestion_batches (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    source TEXT NOT NULL,
    total_rows INTEGER NOT NULL,
    accepted_count INTEGER NOT NULL,
    duplicate_count INTEGER NOT NULL,
    rejected_count INTEGER NOT NULL,
    created_by TEXT NOT NULL,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_batches_tenant_time
    ON ingestion_batches(tenant_id, created_at);

CREATE TABLE IF NOT EXISTS ledger_entries (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    client_ref TEXT NOT NULL,
    external_id TEXT,
    payload_hash TEXT NOT NULL,
    entry_kind TEXT NOT NULL CHECK (entry_kind IN ('transaction', 'reversal', 'correction')),
    tx_type TEXT NOT NULL CHECK (tx_type IN ('deposit', 'withdrawal', 'fee', 'transfer_in', 'transfer_out')),
    currency TEXT NOT NULL,
    amount_minor INTEGER NOT NULL CHECK (amount_minor > 0),
    signed_amount_minor INTEGER NOT NULL CHECK (signed_amount_minor != 0),
    occurred_at TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    batch_id TEXT REFERENCES ingestion_batches(id),
    reverses_entry_id TEXT REFERENCES ledger_entries(id),
    corrects_entry_id TEXT REFERENCES ledger_entries(id),
    reason TEXT,
    counterparty_ref TEXT,
    notes TEXT,
    flags_json TEXT NOT NULL DEFAULT '[]',
    created_by TEXT NOT NULL,
    FOREIGN KEY (tenant_id, client_ref) REFERENCES clients(tenant_id, client_ref)
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_ledger_tenant_ext
    ON ledger_entries(tenant_id, external_id)
    WHERE external_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS uq_ledger_tenant_reversal
    ON ledger_entries(tenant_id, reverses_entry_id)
    WHERE reverses_entry_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_ledger_client_time
    ON ledger_entries(tenant_id, client_ref, occurred_at);

CREATE INDEX IF NOT EXISTS idx_ledger_near_dup
    ON ledger_entries(tenant_id, client_ref, tx_type, currency, amount_minor, occurred_at);

CREATE TABLE IF NOT EXISTS monthly_rollups (
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    client_ref TEXT NOT NULL,
    month TEXT NOT NULL,
    currency TEXT NOT NULL,
    inflows_minor INTEGER NOT NULL DEFAULT 0,
    outflows_minor INTEGER NOT NULL DEFAULT 0,
    fees_minor INTEGER NOT NULL DEFAULT 0,
    net_change_minor INTEGER NOT NULL DEFAULT 0,
    tx_count INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (tenant_id, client_ref, month, currency),
    FOREIGN KEY (tenant_id, client_ref) REFERENCES clients(tenant_id, client_ref)
);

CREATE TABLE IF NOT EXISTS audit_logs (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants(id),
    actor_id TEXT NOT NULL,
    actor_role TEXT NOT NULL,
    action TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    client_ref TEXT,
    before_json TEXT,
    after_json TEXT,
    reason TEXT,
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_audit_tenant_time
    ON audit_logs(tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_audit_tenant_resource
    ON audit_logs(tenant_id, resource_id);

CREATE INDEX IF NOT EXISTS idx_audit_tenant_client
    ON audit_logs(tenant_id, client_ref);

CREATE TRIGGER IF NOT EXISTS prevent_ledger_entries_update
BEFORE UPDATE ON ledger_entries
BEGIN
    SELECT RAISE(ABORT, 'ledger_entries is append-only: updates are forbidden');
END;

CREATE TRIGGER IF NOT EXISTS prevent_ledger_entries_delete
BEFORE DELETE ON ledger_entries
BEGIN
    SELECT RAISE(ABORT, 'ledger_entries is append-only: deletes are forbidden');
END;

CREATE TRIGGER IF NOT EXISTS prevent_audit_logs_update
BEFORE UPDATE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs is append-only: updates are forbidden');
END;

CREATE TRIGGER IF NOT EXISTS prevent_audit_logs_delete
BEFORE DELETE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs is append-only: deletes are forbidden');
END;
"""


def connect(db_path: str) -> sqlite3.Connection:
    conn = sqlite3.connect(db_path, timeout=10.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn


def init_db(db_path: str) -> None:
    conn = connect(db_path)
    try:
        conn.executescript(SCHEMA_SQL)
    finally:
        conn.close()


@contextmanager
def read_conn(db_path: str) -> Iterator[sqlite3.Connection]:
    conn = connect(db_path)
    try:
        yield conn
    finally:
        conn.close()


@contextmanager
def write_tx(db_path: str) -> Iterator[sqlite3.Connection]:
    """Serialize concurrent writers with BEGIN IMMEDIATE and rollback on error."""
    conn = connect(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        yield conn
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()
