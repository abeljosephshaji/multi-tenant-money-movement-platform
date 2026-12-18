# Multi-Tenant Advisory Ledger
Setup: `python -m venv .venv` then `.venv/bin/pip install -r requirements.txt` (`.venv\Scripts\pip` on Windows).
Run API: `.venv/bin/uvicorn ledger.main:app --reload` (`.venv\Scripts\uvicorn` on Windows).
Run tests: `.venv/bin/pytest -v` (`.venv\Scripts\pytest` on Windows).
Docs & bootstrap: `http://127.0.0.1:8000/docs` (`POST /tenants` with `X-Bootstrap-Token: dev-bootstrap-token`).
