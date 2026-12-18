from collections import defaultdict, deque
import threading
import time

from fastapi import HTTPException, status


class TenantRateLimiter:
    """Thread-safe in-memory per-tenant sliding window rate limiter (1-minute window)."""

    def __init__(self, limit_per_minute: int) -> None:
        self.limit = limit_per_minute
        self._lock = threading.Lock()
        self._windows: dict[str, deque[float]] = defaultdict(deque)

    def check(self, tenant_id: str) -> None:
        if self.limit <= 0:
            return
        now = time.monotonic()
        cutoff = now - 60.0
        with self._lock:
            q = self._windows[tenant_id]
            while q and q[0] <= cutoff:
                q.popleft()
            if len(q) >= self.limit:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail="tenant rate limit exceeded; retry shortly",
                    headers={"Retry-After": "60"},
                )
            q.append(now)
