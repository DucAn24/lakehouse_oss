"""Stateless HS256 JWT verification and layer-level RBAC for Catalog API."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import time
from typing import Any, Dict, Optional, Set

from fastapi import Depends, HTTPException
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

VALID_ROLES = ("admin", "analyst", "viewer")
JWT_ISSUER = "lakehouse-portal"

_LAYER_ACCESS: Dict[str, Set[str]] = {
    "admin": {"bronze", "silver", "gold"},
    "analyst": {"bronze", "silver", "gold"},
    "viewer": {"gold"},
}

_bearer_scheme = HTTPBearer(auto_error=False)


class TokenError(ValueError):
    """Raised when a JWT access token fails validation."""


def get_jwt_secret() -> str:
    """Read PORTAL_JWT_SECRET dynamically so test/runtime env changes apply immediately."""
    return os.getenv("PORTAL_JWT_SECRET", "").strip()


def is_auth_enabled() -> bool:
    """Return True when portal JWT authentication is enabled."""
    return bool(get_jwt_secret())


def _b64url_decode(segment: str) -> bytes:
    if not isinstance(segment, str) or not segment:
        raise TokenError("Empty token segment")
    padding = "=" * (-len(segment) % 4)
    try:
        return base64.urlsafe_b64decode((segment + padding).encode("ascii"))
    except (ValueError, TypeError) as exc:
        raise TokenError("Invalid base64url encoding") from exc


def decode_access_token(token: str, secret: Optional[str] = None) -> Dict[str, Any]:
    """Verify and decode an HS256 JWT access token."""
    verify_secret = (secret if secret is not None else get_jwt_secret()).strip()
    if not verify_secret:
        raise TokenError("Authentication secret is not configured")
    if not isinstance(token, str):
        raise TokenError("Token must be a string")

    parts = token.strip().split(".")
    if len(parts) != 3:
        raise TokenError("Invalid token format")

    header_b64, payload_b64, sig_b64 = parts
    try:
        header = json.loads(_b64url_decode(header_b64).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise TokenError("Malformed token header") from exc

    if not isinstance(header, dict) or header.get("alg") != "HS256":
        raise TokenError("Unsupported token algorithm")

    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    expected_sig = hmac.new(verify_secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    actual_sig = _b64url_decode(sig_b64)
    if not hmac.compare_digest(actual_sig, expected_sig):
        raise TokenError("Invalid token signature")

    try:
        payload = json.loads(_b64url_decode(payload_b64).decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise TokenError("Malformed token payload") from exc

    if not isinstance(payload, dict):
        raise TokenError("Invalid token claims")
    if payload.get("iss") != JWT_ISSUER:
        raise TokenError("Invalid token issuer")

    exp = payload.get("exp")
    if not isinstance(exp, (int, float)) or isinstance(exp, bool):
        raise TokenError("Missing or invalid token expiration")
    if time.time() >= exp:
        raise TokenError("Token has expired")

    sub = payload.get("sub")
    if sub is None or str(sub).strip() == "":
        raise TokenError("Missing token subject")

    role = payload.get("role")
    if role not in VALID_ROLES:
        raise TokenError("Invalid role claim")

    return payload


async def get_current_user(
    credentials: Optional[HTTPAuthorizationCredentials] = Depends(_bearer_scheme),
) -> Dict[str, Any]:
    """Authenticate caller from Bearer JWT; returns synthetic dev admin when auth is disabled."""
    if not is_auth_enabled():
        return {"id": 0, "username": "dev", "role": "admin"}

    if not credentials or credentials.scheme.lower() != "bearer" or not credentials.credentials:
        raise HTTPException(
            status_code=401,
            detail="Authentication required",
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        claims = decode_access_token(credentials.credentials)
        user_id = int(claims["sub"])
    except (TokenError, ValueError, KeyError) as exc:
        raise HTTPException(
            status_code=401,
            detail=str(exc) or "Invalid authentication token",
            headers={"WWW-Authenticate": "Bearer"},
        ) from exc

    return {
        "id": user_id,
        "username": str(claims.get("username", "")),
        "role": claims["role"],
    }


def require_roles(*roles: str):
    """FastAPI dependency factory enforcing allowed roles."""
    allowed = set(roles)

    async def _checker(current_user: Dict[str, Any] = Depends(get_current_user)) -> Dict[str, Any]:
        if current_user["role"] not in allowed:
            raise HTTPException(
                status_code=403,
                detail=f"Role '{current_user['role']}' is not authorized for this action",
            )
        return current_user

    return _checker


def allowed_layers_for_role(role: str) -> Set[str]:
    """Return the set of catalog layers visible to a given role."""
    return set(_LAYER_ACCESS.get(role, set()))


def ensure_layer_allowed(user: Dict[str, Any], layer: str) -> None:
    """Raise 403 if the user's role is not permitted to inspect the requested layer."""
    normalized = (layer or "").strip().lower()
    if normalized not in allowed_layers_for_role(user["role"]):
        raise HTTPException(
            status_code=403,
            detail=f"Role '{user['role']}' does not have access to layer '{layer}'",
        )
