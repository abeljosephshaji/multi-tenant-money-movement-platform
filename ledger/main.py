from contextlib import asynccontextmanager
from fastapi import Depends, FastAPI, File, Header, HTTPException, Query, UploadFile, status
from fastapi.responses import StreamingResponse

from ledger.auth import (
    AuthContext,
    create_tenant,
    issue_api_key,
    require_roles,
    verify_bootstrap_token,
)
from ledger.config import Settings, get_settings
from ledger.db import init_db
from ledger.ingest import ingest_bulk, parse_csv_rows
from ledger.ledger_ops import (
    ConflictError,
    NotFoundError,
    correct_entry,
    get_client_balance,
    get_monthly_summary,
    reverse_entry,
)
from ledger.queries import (
    export_client_history_csv,
    get_support_client_lookup,
    list_client_entries,
    query_audit_logs,
)
from ledger.ratelimit import TenantRateLimiter
from ledger.schemas import (
    ApiKeyCreateRequest,
    BulkIngestRequest,
    BulkIngestResponse,
    CorrectionRequest,
    ReversalRequest,
    TenantCreateRequest,
)


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or get_settings()

    @asynccontextmanager
    async def lifespan(application: FastAPI):
        init_db(application.state.db_path)
        yield

    app = FastAPI(
        title="Multi-Tenant Advisory Ledger",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.settings = cfg
    app.state.db_path = cfg.database_path
    app.state.rate_limiter = TenantRateLimiter(cfg.rate_limit_per_minute)

    def _rate_limit(auth: AuthContext) -> None:
        app.state.rate_limiter.check(auth.tenant_id)

    @app.get("/health")
    def health() -> dict:
        return {"status": "ok"}

    def _verify_boot(
        x_bootstrap_token: str | None = Header(default=None, alias="X-Bootstrap-Token"),
    ) -> None:
        verify_bootstrap_token(x_bootstrap_token=x_bootstrap_token, settings=cfg)

    @app.post("/tenants", status_code=status.HTTP_201_CREATED)
    def register_tenant(
        body: TenantCreateRequest,
        _: None = Depends(_verify_boot),
    ) -> dict:
        try:
            return create_tenant(app.state.db_path, body.name)
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc

    @app.post("/tenants/keys", status_code=status.HTTP_201_CREATED)
    def create_tenant_key(
        body: ApiKeyCreateRequest,
        auth: AuthContext = Depends(require_roles(("admin",))),
    ) -> dict:
        _rate_limit(auth)
        try:
            return issue_api_key(
                app.state.db_path,
                auth.tenant_id,
                body.actor_id,
                body.role,
                issued_by=auth,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/transactions/bulk", response_model=BulkIngestResponse)
    def bulk_ingest_json(
        body: BulkIngestRequest,
        auth: AuthContext = Depends(require_roles(("admin", "advisor"))),
    ) -> BulkIngestResponse:
        _rate_limit(auth)
        try:
            return ingest_bulk(app.state.db_path, auth, body.source, body.rows, cfg)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/transactions/bulk-csv", response_model=BulkIngestResponse)
    async def bulk_ingest_csv(
        file: UploadFile = File(...),
        source: str = Query(default="csv_upload", min_length=1, max_length=100),
        auth: AuthContext = Depends(require_roles(("admin", "advisor"))),
    ) -> BulkIngestResponse:
        _rate_limit(auth)
        raw_bytes = await file.read()
        try:
            csv_text = raw_bytes.decode("utf-8-sig")
            rows = parse_csv_rows(csv_text)
            if not rows:
                raise ValueError("CSV contains no data rows")
            return ingest_bulk(app.state.db_path, auth, source, rows, cfg)
        except UnicodeDecodeError as exc:
            raise HTTPException(status_code=400, detail="CSV must be UTF-8 encoded") from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/entries/{entry_id}/reverse")
    def reverse_ledger_entry(
        entry_id: str,
        body: ReversalRequest,
        auth: AuthContext = Depends(require_roles(("admin", "advisor"))),
    ) -> dict:
        _rate_limit(auth)
        try:
            return reverse_entry(app.state.db_path, auth, entry_id, body)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.post("/entries/{entry_id}/correct")
    def correct_ledger_entry(
        entry_id: str,
        body: CorrectionRequest,
        auth: AuthContext = Depends(require_roles(("admin", "advisor"))),
    ) -> dict:
        _rate_limit(auth)
        try:
            return correct_entry(app.state.db_path, auth, entry_id, body)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ConflictError as exc:
            raise HTTPException(status_code=409, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/clients/{client_ref}/balance")
    def client_balance(
        client_ref: str,
        as_of: str | None = Query(default=None),
        recorded_as_of: str | None = Query(default=None),
        auth: AuthContext = Depends(
            require_roles(("admin", "advisor", "analyst", "support"))
        ),
    ) -> dict:
        _rate_limit(auth)
        try:
            result = get_client_balance(
                app.state.db_path,
                auth,
                client_ref,
                as_of=as_of,
                recorded_as_of=recorded_as_of,
            )
            if auth.role == "support":
                return {
                    "client_ref": result["client_ref"],
                    "as_of": result["as_of"],
                    "balances": [
                        {"currency": b["currency"], "balance": b["balance"]}
                        for b in result["balances"]
                    ],
                }
            return result
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/clients/{client_ref}/summary/monthly")
    def client_monthly_summary(
        client_ref: str,
        from_month: str | None = Query(default=None),
        to_month: str | None = Query(default=None),
        auth: AuthContext = Depends(require_roles(("admin", "advisor", "analyst"))),
    ) -> dict:
        _rate_limit(auth)
        try:
            return get_monthly_summary(
                app.state.db_path,
                auth,
                client_ref,
                from_month=from_month,
                to_month=to_month,
            )
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    @app.get("/clients/{client_ref}/entries")
    def client_entries(
        client_ref: str,
        flagged_only: bool = Query(default=False),
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        auth: AuthContext = Depends(
            require_roles(("admin", "advisor", "analyst", "support"))
        ),
    ) -> dict:
        _rate_limit(auth)
        try:
            return list_client_entries(
                app.state.db_path,
                auth,
                client_ref,
                flagged_only=flagged_only and auth.role != "support",
                limit=limit,
                offset=offset,
            )
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/support/clients/{client_ref}")
    def support_client_lookup(
        client_ref: str,
        auth: AuthContext = Depends(require_roles(("admin", "advisor", "support"))),
    ) -> dict:
        _rate_limit(auth)
        try:
            return get_support_client_lookup(app.state.db_path, auth, client_ref)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

    @app.get("/clients/{client_ref}/export")
    def export_client_csv(
        client_ref: str,
        auth: AuthContext = Depends(require_roles(("admin", "advisor", "analyst"))),
    ):
        _rate_limit(auth)
        try:
            # Materialize initial chunk to trigger 404 before streaming headers
            gen = export_client_history_csv(app.state.db_path, auth, client_ref)
            first_chunk = next(gen)
        except NotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc

        def _stream():
            yield first_chunk
            yield from gen

        return StreamingResponse(
            _stream(),
            media_type="text/csv",
            headers={
                "Content-Disposition": f'attachment; filename="{client_ref}-history.csv"'
            },
        )

    @app.get("/audit-logs")
    def list_audit_logs(
        resource_id: str | None = Query(default=None),
        client_ref: str | None = Query(default=None),
        actor_id: str | None = Query(default=None),
        action: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        offset: int = Query(default=0, ge=0),
        auth: AuthContext = Depends(require_roles(("admin", "advisor", "analyst"))),
    ) -> dict:
        _rate_limit(auth)
        return query_audit_logs(
            app.state.db_path,
            auth,
            resource_id=resource_id,
            client_ref=client_ref,
            actor_id=actor_id,
            action=action,
            limit=limit,
            offset=offset,
        )

    return app


app = create_app()
