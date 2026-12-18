from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import hmac
import json
import secrets
import sqlite3
from typing import Iterable
import uuid

from fastapi import Header, HTTPException, Request, status

from ledger.config import Settings, get_settings
from ledger.db import read_conn, write_tx

VALID_ROLES = ("admin", "advisor", "analyst", "support")


@dataclass(frozen=True)
class AuthContext:
    tenant_id: str
    tenant_name: str
    actor_id: str
    role: str
    key_id: str


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def hash_api_key(raw_key: str) -> str:
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def create_tenant(
    db_path: str,
    name: str,
    initial_keys: list[tuple[str, str]] | None = None,
) -> dict:
    """Create a tenant firm and provision initial API keys."""
    clean_name = name.strip()
    if not clean_name:
        raise ValueError("tenant name cannot be empty")

    tenant_id = f"firm_{uuid.uuid4().hex[:12]}"
    now = utc_now_iso()
    key_specs = initial_keys or [
        ("admin-1", "admin"),
        ("advisor-1", "advisor"),
        ("analyst-1", "analyst"),
        ("support-1", "support"),
    ]

    provisioned = []
    with write_tx(db_path) as conn:
        try:
            conn.execute(
                "INSERT INTO tenants (id, name, created_at) VALUES (?, ?, ?)",
                (tenant_id, clean_name, now),
            )
        except sqlite3.IntegrityError as exc:
            raise ValueError(f"tenant {clean_name!r} already exists") from exc

        for actor_id, role in key_specs:
            if role not in VALID_ROLES:
                raise ValueError(f"invalid role: {role!r}")
            raw_key = f"lgr_{secrets.token_urlsafe(24)}"
            key_id = f"key_{uuid.uuid4().hex[:12]}"
            conn.execute(
                """
                INSERT INTO api_keys (id, tenant_id, key_hash, actor_id, role, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (key_id, tenant_id, hash_api_key(raw_key), actor_id, role, now),
            )
            provisioned.append(
                {
                    "key_id": key_id,
                    "actor_id": actor_id,
                    "role": role,
                    "api_key": raw_key,
                }
            )

        conn.execute(
            """
            INSERT INTO audit_logs (
                id, tenant_id, actor_id, actor_role, action,
                resource_type, resource_id, after_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                tenant_id,
                "system",
                "system",
                "tenant.created",
                "tenant",
                tenant_id,
                json.dumps({"name": clean_name}),
                now,
            ),
        )

    return {"tenant_id": tenant_id, "name": clean_name, "api_keys": provisioned}


def issue_api_key(
    db_path: str,
    tenant_id: str,
    actor_id: str,
    role: str,
    issued_by: AuthContext,
) -> dict:
    if role not in VALID_ROLES:
        raise ValueError(f"invalid role: {role!r}")
    clean_actor = actor_id.strip()
    if not clean_actor:
        raise ValueError("actor_id cannot be empty")

    raw_key = f"lgr_{secrets.token_urlsafe(24)}"
    key_id = f"key_{uuid.uuid4().hex[:12]}"
    now = utc_now_iso()

    with write_tx(db_path) as conn:
        conn.execute(
            """
            INSERT INTO api_keys (id, tenant_id, key_hash, actor_id, role, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (key_id, tenant_id, hash_api_key(raw_key), clean_actor, role, now),
        )
        conn.execute(
            """
            INSERT INTO audit_logs (
                id, tenant_id, actor_id, actor_role, action,
                resource_type, resource_id, after_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                str(uuid.uuid4()),
                tenant_id,
                issued_by.actor_id,
                issued_by.role,
                "api_key.issued",
                "api_key",
                key_id,
                json.dumps({"actor_id": clean_actor, "role": role}),
                now,
            ),
        )

    return {"key_id": key_id, "actor_id": clean_actor, "role": role, "api_key": raw_key}


def verify_bootstrap_token(
    x_bootstrap_token: str | None = Header(default=None, alias="X-Bootstrap-Token"),
    settings: Settings = None,
) -> None:
    cfg = settings or get_settings()
    if not x_bootstrap_token or not hmac.compare_digest(
        x_bootstrap_token, cfg.bootstrap_token
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid bootstrap token",
        )


def _extract_raw_key(
    x_api_key: str | None, authorization: str | None
) -> str | None:
    if x_api_key:
        return x_api_key.strip()
    if authorization and authorization.lower().startswith("bearer "):
        return authorization[7:].strip()
    return None


def get_auth_context(
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    authorization: str | None = Header(default=None, alias="Authorization"),
) -> AuthContext:
    raw_key = _extract_raw_key(x_api_key, authorization)
    if not raw_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="missing API key",
        )

    db_path: str = request.app.state.db_path
    key_digest = hash_api_key(raw_key)
    with read_conn(db_path) as conn:
        row = conn.execute(
            """
            SELECT k.id AS key_id, k.tenant_id, t.name AS tenant_name,
                   k.actor_id, k.role, k.revoked_at
            FROM api_keys k
            JOIN tenants t ON t.id = k.tenant_id
            WHERE k.key_hash = ?
            """,
            (key_digest,),
        ).fetchone()

    if row is None or row["revoked_at"] is not None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="invalid or revoked API key",
        )

    return AuthContext(
        tenant_id=row["tenant_id"],
        tenant_name=row["tenant_name"],
        actor_id=row["actor_id"],
        role=row["role"],
        key_id=row["key_id"],
    )


def require_roles(allowed: Iterable[str]):
    allowed_set = frozenset(allowed)

    def _dependency(request: Request, x_api_key: str | None = Header(default=None, alias="X-API-Key"), authorization: str | None = Header(default=None, alias="Authorization")) -> AuthContext:
        ctx = get_auth_context(request, x_api_key=x_api_key, authorization=authorization)
        if ctx.role not in allowed_set:
            raise HTTPException(
                status_code=status.HTTP_403_FORBIDDEN,
                detail=f"role '{ctx.role}' is not permitted for this operation",
            )
        return ctx

    return _dependency
