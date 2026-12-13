"""Password hashing, HS256 JWT tokens, and RBAC permission helpers."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import time
from typing import Any, Dict, Optional, Tuple

VALID_ROLES = ("admin", "analyst", "viewer")
JWT_ISSUER = "lakehouse-portal"

ROLE_PERMISSIONS: Dict[str, Dict[str, Any]] = {
    "admin": {
        "allowed_layers": ["bronze", "silver", "gold"],
        "can_execute_sql": True,
        "can_manage_users": True,
        "can_invalidate_cache": True,
        "can_use_chat": True,
        "can_view_dashboard": True,
    },
    "analyst": {
        "allowed_layers": ["bronze", "silver", "gold"],
        "can_execute_sql": True,
        "can_manage_users": False,
        "can_invalidate_cache": True,
        "can_use_chat": True,
        "can_view_dashboard": True,
    },
    "viewer": {
        "allowed_layers": ["gold"],
        "can_execute_sql": False,
        "can_manage_users": False,
        "can_invalidate_cache": False,
        "can_use_chat": True,
        "can_view_dashboard": True,
    },
}


class TokenError(ValueError):
    """Raised when a JWT access token is malformed, expired, or fails verification."""


def permissions_for_role(role: str) -> Dict[str, Any]:
    """Return a copy of the capability map for a valid role."""
    if role not in ROLE_PERMISSIONS:
        raise ValueError(f"Invalid role '{role}'. Must be one of: {', '.join(VALID_ROLES)}")
    perms = ROLE_PERMISSIONS[role]
    return {
        **perms,
        "allowed_layers": list(perms["allowed_layers"]),
    }


def get_jwt_secret() -> str:
    """Read PORTAL_JWT_SECRET dynamically so runtime/test env changes take effect immediately."""
    return os.getenv("PORTAL_JWT_SECRET", "").strip()


def is_auth_enabled() -> bool:
    """Return True when portal JWT authentication is enabled."""
    return bool(get_jwt_secret())


def get_jwt_expire_seconds() -> int:
    """Return access token lifetime in seconds from PORTAL_JWT_EXPIRE_MINUTES (min 5 min)."""
    raw = os.getenv("PORTAL_JWT_EXPIRE_MINUTES", "480").strip()
    try:
        minutes = int(raw)
    except ValueError:
        minutes = 480
    return max(minutes, 5) * 60


def validate_password_strength(password: str) -> None:
    """Ensure password meets length bounds (8-128 characters)."""
    if not isinstance(password, str) or len(password) < 8 or len(password) > 128:
        raise ValueError("Password must be between 8 and 128 characters.")


def hash_password(password: str, iterations: int = 600_000) -> str:
    """Hash a password with PBKDF2-HMAC-SHA256 and a random 16-byte salt."""
    validate_password_strength(password)
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    b64_salt = base64.urlsafe_b64encode(salt).decode("ascii")
    b64_hash = base64.urlsafe_b64encode(digest).decode("ascii")
    return f"pbkdf2_sha256${iterations}${b64_salt}${b64_hash}"


def verify_password(password: str, stored_hash: str) -> bool:
    """Verify a plaintext password against a stored PBKDF2-HMAC-SHA256 hash."""
    if not isinstance(password, str) or not isinstance(stored_hash, str):
        return False
    if len(password) > 128:
        return False
    parts = stored_hash.split("$")
    if len(parts) != 4 or parts[0] != "pbkdf2_sha256":
        return False
    try:
        iterations = int(parts[1])
        if iterations <= 0:
            return False
        salt = base64.urlsafe_b64decode(parts[2].encode("ascii"))
        expected = base64.urlsafe_b64decode(parts[3].encode("ascii"))
    except (ValueError, TypeError):
        return False

    actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, iterations)
    return hmac.compare_digest(actual, expected)


# Precomputed dummy hash for constant-time rejection of unknown usernames
_DUMMY_HASH = hash_password("dummy-timing-guard-password")


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(segment: str) -> bytes:
    if not isinstance(segment, str) or not segment:
        raise TokenError("Empty token segment")
    padding = "=" * (-len(segment) % 4)
    try:
        return base64.urlsafe_b64decode((segment + padding).encode("ascii"))
    except (ValueError, TypeError) as exc:
        raise TokenError("Invalid base64url encoding") from exc


def create_access_token(
    user: Dict[str, Any],
    secret: Optional[str] = None,
    expires_in: Optional[int] = None,
) -> Tuple[str, int]:
    """Create a signed HS256 JWT access token for a user record."""
    signing_secret = (secret if secret is not None else get_jwt_secret()).strip()
    if not signing_secret:
        raise RuntimeError("PORTAL_JWT_SECRET is not configured")

    ttl = expires_in if expires_in is not None else get_jwt_expire_seconds()
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": str(user["id"]),
        "username": user["username"],
        "full_name": user.get("full_name", "") or "",
        "role": user["role"],
        "ver": int(user.get("token_version", 1)),
        "iss": JWT_ISSUER,
        "iat": now,
        "exp": now + ttl,
    }

    header_b64 = _b64url_encode(json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    payload_b64 = _b64url_encode(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    signing_input = f"{header_b64}.{payload_b64}".encode("ascii")
    sig = hmac.new(signing_secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    token = f"{header_b64}.{payload_b64}.{_b64url_encode(sig)}"
    return token, ttl


def decode_access_token(token: str, secret: Optional[str] = None) -> Dict[str, Any]:
    """Verify and decode an HS256 JWT access token, raising TokenError on any failure."""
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
