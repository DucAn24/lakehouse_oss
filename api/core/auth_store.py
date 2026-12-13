"""PostgreSQL (and SQLite test) user store for Portal authentication and RBAC."""

from __future__ import annotations

import logging
import os
import re
import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Dict, Iterator, List, Optional, Tuple

from core.security import (
    VALID_ROLES,
    _DUMMY_HASH,
    hash_password,
    permissions_for_role,
    verify_password,
)

logger = logging.getLogger(__name__)

_USERNAME_RE = re.compile(r"^[a-z0-9_.-]{3,64}$")
_DB_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class AuthStoreError(Exception):
    """Base exception for user store errors."""


class DuplicateUserError(AuthStoreError):
    """Raised when attempting to create a user with an existing username."""


class UserNotFoundError(AuthStoreError):
    """Raised when a requested user ID does not exist."""


class InvalidCredentialsError(AuthStoreError):
    """Raised when username/password authentication fails."""


class AccountDisabledError(AuthStoreError):
    """Raised when a disabled user attempts to sign in."""


class AdminConstraintError(AuthStoreError):
    """Raised when an operation would violate admin self-protection or last-admin invariants."""


_USER_COLUMNS = (
    "id, username, full_name, email, password_hash, role, "
    "is_active, token_version, created_at, updated_at, last_login_at"
)

_init_lock = threading.Lock()
_initialized_target: Optional[str] = None


def _get_backend_target() -> Tuple[str, str]:
    """Return ('sqlite', path) when AUTH_DB_SQLITE_PATH is set, else ('postgres', dsn_key)."""
    sqlite_path = os.getenv("AUTH_DB_SQLITE_PATH", "").strip()
    if sqlite_path:
        return "sqlite", sqlite_path

    host = os.getenv("POSTGRES_HOST", "postgres").strip()
    port = os.getenv("POSTGRES_PORT", "5432").strip()
    user = os.getenv("POSTGRES_USER", "postgres").strip()
    db_name = os.getenv("PORTAL_AUTH_DB", "portal").strip() or "portal"
    if not _DB_NAME_RE.fullmatch(db_name):
        raise ValueError(f"Invalid PORTAL_AUTH_DB identifier: '{db_name}'")
    return "postgres", f"{host}:{port}/{db_name}?user={user}"


def _connect_postgres(dbname: str):
    """Lazy-import psycopg2 and open a PostgreSQL connection."""
    import psycopg2  # noqa: WPS433 — lazy import keeps host tests dependency-free
    import psycopg2.extras

    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        user=os.getenv("POSTGRES_USER", "postgres"),
        password=os.getenv("POSTGRES_PASSWORD", ""),
        dbname=dbname,
        cursor_factory=psycopg2.extras.RealDictCursor,
    )


def _ensure_postgres_database(auth_db: str) -> None:
    """Create the portal auth database if it does not yet exist on Postgres."""
    maintenance_db = os.getenv("POSTGRES_DB", "orders").strip() or "orders"
    conn = _connect_postgres(maintenance_db)
    try:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (auth_db,))
            exists = cur.fetchone() is not None
            if not exists:
                cur.execute(f'CREATE DATABASE "{auth_db}"')
                logger.info("Created PostgreSQL auth database '%s'", auth_db)
    finally:
        conn.close()


@contextmanager
def _db_connection(backend: str, target: str) -> Iterator[Tuple[str, Any]]:
    """Open a transactional connection to SQLite or PostgreSQL."""
    if backend == "sqlite":
        conn = sqlite3.connect(target)
        conn.row_factory = sqlite3.Row
        try:
            yield backend, conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
        return

    auth_db = os.getenv("PORTAL_AUTH_DB", "portal").strip() or "portal"
    conn = _connect_postgres(auth_db)
    try:
        yield backend, conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _sql(backend: str, query: str) -> str:
    """Translate %s placeholders to ? when running against SQLite."""
    return query.replace("%s", "?") if backend == "sqlite" else query


def _fetch_one(backend: str, conn: Any, query: str, params: Tuple[Any, ...] = ()) -> Optional[Dict[str, Any]]:
    cur = conn.cursor()
    try:
        cur.execute(_sql(backend, query), params)
        row = cur.fetchone()
        return dict(row) if row is not None else None
    finally:
        cur.close()


def _fetch_all(backend: str, conn: Any, query: str, params: Tuple[Any, ...] = ()) -> List[Dict[str, Any]]:
    cur = conn.cursor()
    try:
        cur.execute(_sql(backend, query), params)
        return [dict(row) for row in cur.fetchall()]
    finally:
        cur.close()


def _execute(backend: str, conn: Any, query: str, params: Tuple[Any, ...] = ()) -> int:
    cur = conn.cursor()
    try:
        cur.execute(_sql(backend, query), params)
        return cur.rowcount
    finally:
        cur.close()


def _format_ts(value: Any) -> Optional[str]:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def _format_user(row: Dict[str, Any]) -> Dict[str, Any]:
    role = row["role"]
    return {
        "id": int(row["id"]),
        "username": row["username"],
        "full_name": row.get("full_name") or "",
        "email": row.get("email") or "",
        "role": role,
        "is_active": bool(row["is_active"]),
        "token_version": int(row.get("token_version") or 1),
        "created_at": _format_ts(row.get("created_at")),
        "updated_at": _format_ts(row.get("updated_at")),
        "last_login_at": _format_ts(row.get("last_login_at")),
        "permissions": permissions_for_role(role),
    }


def normalize_username(username: str) -> str:
    """Validate and normalize a portal username."""
    if not isinstance(username, str):
        raise ValueError("Username must be a string.")
    cleaned = username.strip().lower()
    if not _USERNAME_RE.fullmatch(cleaned):
        raise ValueError(
            "Username must be 3-64 characters using lowercase letters, digits, '.', '_', or '-'."
        )
    return cleaned


def validate_role(role: str) -> str:
    """Validate role membership."""
    if role not in VALID_ROLES:
        raise ValueError(f"Role must be one of: {', '.join(VALID_ROLES)}")
    return role


def ensure_initialized() -> None:
    """Create the portal_users table and idempotently seed the initial admin account."""
    global _initialized_target
    backend, target = _get_backend_target()
    target_key = f"{backend}:{target}"

    with _init_lock:
        if _initialized_target == target_key:
            return

        if backend == "postgres":
            auth_db = os.getenv("PORTAL_AUTH_DB", "portal").strip() or "portal"
            _ensure_postgres_database(auth_db)

        with _db_connection(backend, target) as (b, conn):
            cur = conn.cursor()
            try:
                if b == "sqlite":
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS portal_users (
                            id INTEGER PRIMARY KEY AUTOINCREMENT,
                            username TEXT NOT NULL UNIQUE,
                            full_name TEXT NOT NULL DEFAULT '',
                            email TEXT NOT NULL DEFAULT '',
                            password_hash TEXT NOT NULL,
                            role TEXT NOT NULL,
                            is_active INTEGER NOT NULL DEFAULT 1,
                            token_version INTEGER NOT NULL DEFAULT 1,
                            created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            last_login_at TEXT
                        )
                        """
                    )
                else:
                    cur.execute(
                        """
                        CREATE TABLE IF NOT EXISTS portal_users (
                            id SERIAL PRIMARY KEY,
                            username VARCHAR(64) NOT NULL UNIQUE,
                            full_name VARCHAR(128) NOT NULL DEFAULT '',
                            email VARCHAR(255) NOT NULL DEFAULT '',
                            password_hash TEXT NOT NULL,
                            role VARCHAR(16) NOT NULL,
                            is_active BOOLEAN NOT NULL DEFAULT TRUE,
                            token_version INTEGER NOT NULL DEFAULT 1,
                            created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
                            last_login_at TIMESTAMPTZ
                        )
                        """
                    )
            finally:
                cur.close()

            count_row = _fetch_one(b, conn, "SELECT COUNT(*) AS cnt FROM portal_users")
            user_count = int(count_row["cnt"]) if count_row else 0
            if user_count == 0:
                admin_password = os.getenv("PORTAL_ADMIN_PASSWORD", "").strip()
                if admin_password:
                    admin_user = normalize_username(os.getenv("PORTAL_ADMIN_USER", "admin") or "admin")
                    jwt_secret = os.getenv("PORTAL_JWT_SECRET", "").strip()
                    if jwt_secret == "YOUR_PORTAL_JWT_SECRET" or admin_password == "YOUR_PORTAL_ADMIN_PASSWORD":
                        logger.warning(
                            "Default placeholder PORTAL_JWT_SECRET or PORTAL_ADMIN_PASSWORD detected; "
                            "change these values in .env before non-local deployment."
                        )
                    pw_hash = hash_password(admin_password)
                    _execute(
                        b,
                        conn,
                        """
                        INSERT INTO portal_users (username, full_name, email, password_hash, role, is_active)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                        (admin_user, "Portal Administrator", "", pw_hash, "admin", 1 if b == "sqlite" else True),
                    )
                    logger.info("Seeded initial portal admin user '%s'", admin_user)

        _initialized_target = target_key


def _active_literal(backend: str, value: bool) -> Any:
    return (1 if value else 0) if backend == "sqlite" else bool(value)


def _count_other_active_admins(backend: str, conn: Any, exclude_id: int) -> int:
    active_val = _active_literal(backend, True)
    row = _fetch_one(
        backend,
        conn,
        "SELECT COUNT(*) AS cnt FROM portal_users WHERE role = %s AND is_active = %s AND id != %s",
        ("admin", active_val, exclude_id),
    )
    return int(row["cnt"]) if row else 0


def authenticate(username: str, password: str) -> Dict[str, Any]:
    """Verify username and password, returning the formatted user record."""
    ensure_initialized()
    cleaned = username.strip().lower() if isinstance(username, str) else ""
    if not cleaned or not isinstance(password, str) or not password:
        verify_password("timing-guard", _DUMMY_HASH)
        raise InvalidCredentialsError("Invalid username or password")

    backend, target = _get_backend_target()
    with _db_connection(backend, target) as (b, conn):
        row = _fetch_one(
            b,
            conn,
            f"SELECT {_USER_COLUMNS} FROM portal_users WHERE username = %s",
            (cleaned,),
        )
        if row is None:
            verify_password(password, _DUMMY_HASH)
            raise InvalidCredentialsError("Invalid username or password")

        if not verify_password(password, row["password_hash"]):
            raise InvalidCredentialsError("Invalid username or password")

        if not bool(row["is_active"]):
            raise AccountDisabledError("Account is disabled. Contact an administrator.")

        _execute(
            b,
            conn,
            "UPDATE portal_users SET last_login_at = CURRENT_TIMESTAMP WHERE id = %s",
            (row["id"],),
        )
        updated = _fetch_one(
            b,
            conn,
            f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s",
            (row["id"],),
        )
        return _format_user(updated or row)


def get_user_by_id(user_id: int) -> Optional[Dict[str, Any]]:
    """Fetch a single user by primary key."""
    ensure_initialized()
    backend, target = _get_backend_target()
    with _db_connection(backend, target) as (b, conn):
        row = _fetch_one(
            b,
            conn,
            f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s",
            (user_id,),
        )
        return _format_user(row) if row is not None else None


def list_users() -> List[Dict[str, Any]]:
    """Return all portal users ordered by ID."""
    ensure_initialized()
    backend, target = _get_backend_target()
    with _db_connection(backend, target) as (b, conn):
        rows = _fetch_all(b, conn, f"SELECT {_USER_COLUMNS} FROM portal_users ORDER BY id ASC")
        return [_format_user(r) for r in rows]


def create_user(
    *,
    username: str,
    password: str,
    role: str,
    full_name: str = "",
    email: str = "",
    is_active: bool = True,
) -> Dict[str, Any]:
    """Create a new portal user account."""
    ensure_initialized()
    clean_username = normalize_username(username)
    clean_role = validate_role(role)
    pw_hash = hash_password(password)
    clean_name = (full_name or "").strip()[:128]
    clean_email = (email or "").strip()[:255]

    backend, target = _get_backend_target()
    with _db_connection(backend, target) as (b, conn):
        existing = _fetch_one(b, conn, "SELECT id FROM portal_users WHERE username = %s", (clean_username,))
        if existing is not None:
            raise DuplicateUserError(f"Username '{clean_username}' already exists")

        cur = conn.cursor()
        try:
            active_val = _active_literal(b, is_active)
            if b == "sqlite":
                cur.execute(
                    _sql(
                        b,
                        """
                        INSERT INTO portal_users (username, full_name, email, password_hash, role, is_active)
                        VALUES (%s, %s, %s, %s, %s, %s)
                        """,
                    ),
                    (clean_username, clean_name, clean_email, pw_hash, clean_role, active_val),
                )
                new_id = int(cur.lastrowid)
            else:
                cur.execute(
                    """
                    INSERT INTO portal_users (username, full_name, email, password_hash, role, is_active)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    RETURNING id
                    """,
                    (clean_username, clean_name, clean_email, pw_hash, clean_role, active_val),
                )
                new_id = int(cur.fetchone()["id"])
        except sqlite3.IntegrityError as exc:
            raise DuplicateUserError(f"Username '{clean_username}' already exists") from exc
        except Exception as exc:
            if exc.__class__.__name__ == "UniqueViolation":
                raise DuplicateUserError(f"Username '{clean_username}' already exists") from exc
            raise
        finally:
            cur.close()

        row = _fetch_one(b, conn, f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s", (new_id,))
        return _format_user(row)


def update_user(
    user_id: int,
    *,
    actor_id: int,
    full_name: Optional[str] = None,
    email: Optional[str] = None,
    role: Optional[str] = None,
    is_active: Optional[bool] = None,
    password: Optional[str] = None,
) -> Dict[str, Any]:
    """Update a user's profile, role, active state, or password, revoking tokens on privilege/password change."""
    ensure_initialized()
    backend, target = _get_backend_target()
    with _db_connection(backend, target) as (b, conn):
        existing = _fetch_one(
            b,
            conn,
            f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s",
            (user_id,),
        )
        if existing is None:
            raise UserNotFoundError(f"User {user_id} not found")

        if actor_id == user_id and is_active is False:
            raise AdminConstraintError("You cannot deactivate your own account.")
        if actor_id == user_id and role is not None and role != "admin":
            raise AdminConstraintError("You cannot remove your own admin role.")

        was_active_admin = existing["role"] == "admin" and bool(existing["is_active"])
        removing_admin = (is_active is False) or (role is not None and role != "admin")
        if was_active_admin and removing_admin and _count_other_active_admins(b, conn, user_id) < 1:
            raise AdminConstraintError("At least one active administrator is required.")

        sets: List[str] = []
        params: List[Any] = []
        revoke_tokens = False

        if full_name is not None:
            sets.append("full_name = %s")
            params.append(full_name.strip()[:128])
        if email is not None:
            sets.append("email = %s")
            params.append(email.strip()[:255])
        if role is not None:
            clean_role = validate_role(role)
            if clean_role != existing["role"]:
                revoke_tokens = True
            sets.append("role = %s")
            params.append(clean_role)
        if is_active is not None:
            if bool(is_active) != bool(existing["is_active"]):
                revoke_tokens = True
            sets.append("is_active = %s")
            params.append(_active_literal(b, is_active))
        if password is not None and password != "":
            sets.append("password_hash = %s")
            params.append(hash_password(password))
            revoke_tokens = True

        if revoke_tokens:
            sets.append("token_version = token_version + 1")

        if sets:
            sets.append("updated_at = CURRENT_TIMESTAMP")
            params.append(user_id)
            _execute(
                b,
                conn,
                f"UPDATE portal_users SET {', '.join(sets)} WHERE id = %s",
                tuple(params),
            )

        updated = _fetch_one(b, conn, f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s", (user_id,))
        return _format_user(updated)


def change_own_password(user_id: int, *, current_password: str, new_password: str) -> Dict[str, Any]:
    """Verify current password, update to new password, and bump token_version."""
    ensure_initialized()
    backend, target = _get_backend_target()
    with _db_connection(backend, target) as (b, conn):
        existing = _fetch_one(
            b,
            conn,
            f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s",
            (user_id,),
        )
        if existing is None:
            raise UserNotFoundError(f"User {user_id} not found")
        if not verify_password(current_password, existing["password_hash"]):
            raise InvalidCredentialsError("Current password is incorrect")

        new_hash = hash_password(new_password)
        _execute(
            b,
            conn,
            """
            UPDATE portal_users
            SET password_hash = %s, token_version = token_version + 1, updated_at = CURRENT_TIMESTAMP
            WHERE id = %s
            """,
            (new_hash, user_id),
        )
        updated = _fetch_one(b, conn, f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s", (user_id,))
        return _format_user(updated)


def delete_user(user_id: int, *, actor_id: int) -> None:
    """Delete a user account while guarding against self-deletion and removing the last active admin."""
    ensure_initialized()
    if actor_id == user_id:
        raise AdminConstraintError("You cannot delete your own account.")

    backend, target = _get_backend_target()
    with _db_connection(backend, target) as (b, conn):
        existing = _fetch_one(
            b,
            conn,
            f"SELECT {_USER_COLUMNS} FROM portal_users WHERE id = %s",
            (user_id,),
        )
        if existing is None:
            raise UserNotFoundError(f"User {user_id} not found")

        if existing["role"] == "admin" and bool(existing["is_active"]):
            if _count_other_active_admins(b, conn, user_id) == 0:
                raise AdminConstraintError("At least one active administrator is required.")

        _execute(b, conn, "DELETE FROM portal_users WHERE id = %s", (user_id,))
