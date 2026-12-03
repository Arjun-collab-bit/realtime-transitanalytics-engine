"""JWT and rate-limiter tests (Redis replaced by fakeredis)."""
import time

import fakeredis.aioredis
import jwt
import pytest
from fastapi import HTTPException

import auth
from ratelimit import RateLimiter


def test_login_and_token_roundtrip():
    role = auth.authenticate("dispatcher", "dispatcher123")
    assert role == "dispatcher"
    claims = auth.decode_token(auth.issue_token("dispatcher", role))
    assert claims["sub"] == "dispatcher" and claims["role"] == "dispatcher"


def test_wrong_password_rejected():
    assert auth.authenticate("dispatcher", "nope") is None
    assert auth.authenticate("nobody", "x") is None


@pytest.mark.parametrize("token", [None, "garbage", jwt.encode({"sub": "x"}, "other-secret", algorithm="HS256")])
def test_invalid_tokens_rejected(token):
    with pytest.raises(HTTPException) as exc:
        auth.decode_token(token)
    assert exc.value.status_code == 401


def test_expired_token_rejected():
    tok = jwt.encode({"sub": "x", "exp": int(time.time()) - 10}, auth.JWT_SECRET, algorithm="HS256")
    with pytest.raises(HTTPException) as exc:
        auth.decode_token(tok)
    assert exc.value.detail == "token expired"


@pytest.mark.asyncio
async def test_sliding_window_limit():
    r = fakeredis.aioredis.FakeRedis(decode_responses=True)
    rl = RateLimiter(r, limit=5, window_s=60)
    results = [await rl.hit("user:a") for _ in range(7)]
    assert [ok for ok, _ in results] == [True] * 5 + [False] * 2
    assert results[-1][1] >= 1                     # Retry-After seconds
    assert (await rl.hit("user:b"))[0] is True     # limits are per client


@pytest.mark.asyncio
async def test_rate_limiter_fails_open_without_redis():
    class Broken:
        def pipeline(self, **kw):
            raise ConnectionError("redis down")
    assert (await RateLimiter(Broken(), limit=1).hit("user:a")) == (True, 0)
