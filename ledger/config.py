import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    database_path: str = os.getenv("LEDGER_DB_PATH", "ledger.db")
    bootstrap_token: str = os.getenv("LEDGER_BOOTSTRAP_TOKEN", "dev-bootstrap-token")
    large_amount_minor_threshold: int = int(
        os.getenv("LEDGER_LARGE_AMOUNT_MINOR_THRESHOLD", "10000000")  # e.g. 100,000.00 USD
    )
    rate_limit_per_minute: int = int(os.getenv("LEDGER_RATE_LIMIT_PER_MINUTE", "600"))
    max_bulk_rows: int = int(os.getenv("LEDGER_MAX_BULK_ROWS", "5000"))


def get_settings() -> Settings:
    return Settings(
        database_path=os.getenv("LEDGER_DB_PATH", "ledger.db"),
        bootstrap_token=os.getenv("LEDGER_BOOTSTRAP_TOKEN", "dev-bootstrap-token"),
        large_amount_minor_threshold=int(
            os.getenv("LEDGER_LARGE_AMOUNT_MINOR_THRESHOLD", "10000000")
        ),
        rate_limit_per_minute=int(os.getenv("LEDGER_RATE_LIMIT_PER_MINUTE", "600")),
        max_bulk_rows=int(os.getenv("LEDGER_MAX_BULK_ROWS", "5000")),
    )
