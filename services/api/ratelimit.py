"""Distributed sliding-window rate limiter backed by Redis.

Each request adds a timestamp to a sorted set per client; entries older than
the window are removed and the remaining count is compared to the limit. All
API replicas share the same Redis, so the limit holds across the cluster.
If Redis is unreachable the limiter fails open (requests are allowed), so a
cache outage never takes the whole API down.
"""
from __future__ import annotations

import logging
import os
import time
import uuid

from fastapi import HTTPException, Request

log = logging.getLogger("ratelimit")

LIMIT = int(os.getenv("RATE_LIMIT_PER_MIN", "120"))
WINDOW_S = 60


class RateLimiter:
    def __init__(self, redis, limit: int = LIMIT, window_s: int = WINDOW_S):
        self.redis, self.limit, self.window_s = redis, limit, window_s

    async def hit(self, client_key: str) -> tuple[bool, int]:
        """Record a request. Returns (allowed, seconds until a slot frees up)."""
        now = time.time()
        key = f"ratelimit:{client_key}"
        try:
            pipe = self.redis.pipeline(transaction=True)
            pipe.zremrangebyscore(key, 0, now - self.window_s)
            pipe.zadd(key, {f"{now}:{uuid.uuid4().hex[:6]}": now})
            pipe.zcard(key)
            pipe.zrange(key, 0, 0, withscores=True)
            pipe.expire(key, self.window_s + 1)
            _, _, count, oldest, _ = await pipe.execute()
        except Exception as exc:
            log.warning("rate limiter unavailable, failing open: %s", exc)
            return True, 0
        if count > self.limit:
            retry = int(self.window_s - (now - oldest[0][1])) + 1 if oldest else self.window_s
            return False, max(1, retry)
        return True, 0


def client_key(request: Request, user: dict | None) -> str:
    if user and user.get("sub"):
        return f"user:{user['sub']}"
    fwd = request.headers.get("x-forwarded-for")
    return f"ip:{(fwd.split(',')[0].strip() if fwd else request.client.host if request.client else 'unknown')}"


async def enforce(limiter: RateLimiter, request: Request, user: dict | None) -> None:
    ok, retry = await limiter.hit(client_key(request, user))
    if not ok:
        raise HTTPException(429, "rate limit exceeded", headers={"Retry-After": str(retry)})
