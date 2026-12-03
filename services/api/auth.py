"""JWT authentication for REST and WebSocket clients.

Demo users come from the DEMO_USERS environment variable
("name:password:role,..."). Passwords are compared as salted SHA-256 hashes
in constant time; a real deployment would use an identity provider instead.
"""
from __future__ import annotations

import hashlib
import hmac
import os
import time

import jwt
from fastapi import Depends, HTTPException, status
from fastapi.security import OAuth2PasswordBearer

JWT_SECRET = os.getenv("JWT_SECRET", "change-me-in-production-please-32b")
JWT_ALG = "HS256"
TOKEN_TTL_S = int(os.getenv("TOKEN_TTL_S", "3600"))
_SALT = os.getenv("PASSWORD_SALT", "transit-demo-salt")


def _hash(pw: str) -> str:
    return hashlib.sha256((_SALT + pw).encode()).hexdigest()


def _load_users() -> dict[str, tuple[str, str]]:
    raw = os.getenv("DEMO_USERS", "dispatcher:dispatcher123:dispatcher,viewer:viewer123:viewer")
    users = {}
    for entry in raw.split(","):
        name, pw, role = entry.strip().split(":")
        users[name] = (_hash(pw), role)
    return users


USERS = _load_users()
oauth2 = OAuth2PasswordBearer(tokenUrl="/api/v1/auth/token", auto_error=False)


def authenticate(username: str, password: str) -> str | None:
    rec = USERS.get(username)
    if rec is None or not hmac.compare_digest(rec[0], _hash(password)):
        return None
    return rec[1]


def issue_token(username: str, role: str) -> str:
    now = int(time.time())
    return jwt.encode({"sub": username, "role": role, "iat": now, "exp": now + TOKEN_TTL_S},
                      JWT_SECRET, algorithm=JWT_ALG)


def decode_token(token: str | None) -> dict:
    if not token:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "missing token",
                            headers={"WWW-Authenticate": "Bearer"})
    try:
        return jwt.decode(token, JWT_SECRET, algorithms=[JWT_ALG])
    except jwt.ExpiredSignatureError:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "token expired",
                            headers={"WWW-Authenticate": "Bearer"})
    except jwt.InvalidTokenError:
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, "invalid token",
                            headers={"WWW-Authenticate": "Bearer"})


async def current_user(token: str | None = Depends(oauth2)) -> dict:
    return decode_token(token)
