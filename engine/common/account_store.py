# -*- coding: utf-8 -*-
"""Account result store helpers.

Production data is stored in SQLite so concurrent registration tasks update a
single account row instead of rewriting the complete JSON export.  Explicit
non-production paths retain the JSON backend used by imports and tests.
"""

from __future__ import annotations

import base64
import csv
import io
import json
import math
import os
import re
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock
from typing import Any, Iterable

try:  # Linux in production; fallback keeps the module importable elsewhere.
    import fcntl  # type: ignore
except Exception:  # pragma: no cover - non-posix fallback
    fcntl = None  # type: ignore[assignment]

from config import ROOT
from common.country_identity import country_code_from_proxy
from common.registration_profile import has_registration_profile, registration_profile_required
from common.registration_traffic import public_registration_metrics

ACCOUNTS_FILE = ROOT / "data" / "registered_accounts.json"
ACCOUNTS_DB_FILE = ROOT / "data" / "registered_accounts.sqlite3"

_ACCOUNT_STORE_LOCK = RLock()
_SQLITE_SCHEMA_LOCK = RLock()
_SQLITE_SCHEMA_READY: set[tuple[str, int]] = set()
_ACCOUNT_SNAPSHOT_LOCK = RLock()
_ACCOUNT_SNAPSHOT_CACHE: dict[Path, tuple[tuple[int, int, int], list[dict[str, Any]]]] = {}
_EMAIL_RE = re.compile(r"^[^\s@]+@[^\s@]+\.[^\s@]+$")
_FIELD_ORDER = (
    "email",
    "password",
    "totp_secret",
    "mfa_enabled",
    "mfa_factor_type",
    "mfa_factor_id",
    "access_token",
    "session_token",
    "account_id",
    "plan_type",
    "expires_at",
    "proxy",
    "network_exit",
    "registration_method",
    "registration_state",
    "browser_type",
    "group_id",
    "source_type",
        "registered_at",
        "last_invalid_at",
        "updated_at",
    "session",
)
_CLEARABLE_FIELDS = frozenset(
    {
        "health_error",
        "health_probe_error",
        "last_token_refresh_error",
        "access_token_error",
        "last_reauth_error",
        "last_reauth_failed_at",
        "last_recovery_block_reason",
        "c2a_upload_error",
        "reauth_blocked_reason",
        "security_completion_error",
        "security_completion_failed_at",
        "security_password_candidate",
        "security_password_previous",
        "security_password_change_pending",
        "security_password_change_phase",
        "password_reset_required",
        "credentials_unverified",
        "mfa_enrollment_pending",
        "registration_profile_required",
        "registration_identity_required",
        "identity_recovery_attempts",
        "auto_recovery_attempts",
        "secondary_recovery_attempts",
        "recovery_proxy_failures",
        "recovery_next_attempt_at",
        "recovery_disposition",
        "recovery_failure_kind",
        "recovery_recycled_at",
    }
)


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _s(value: Any = "") -> str:
    return str(value if value is not None else "").strip()


def _norm_email(value: Any = "") -> str:
    email = _s(value).lower()
    return email if _EMAIL_RE.match(email) else ""


def _base_email(value: Any = "") -> str:
    email = _norm_email(value)
    if not email:
        return ""
    local, domain = email.rsplit("@", 1)
    return f"{local.split('+', 1)[0]}@{domain}"


def _truthy(value: Any) -> bool:
    if value is None:
        return False
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return bool(value.strip())
    if isinstance(value, (list, tuple, set, dict)):
        return bool(value)
    return True


def _public_network_exit(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict) or value.get("ok") is not True:
        return {}
    ip = _s(value.get("ip"))[:64]
    country = _s(value.get("country")).upper()[:8]
    country_name = _s(value.get("country_name"))[:40]
    if not ip or not re.fullmatch(r"[0-9A-Fa-f:.]{3,64}", ip):
        return {}
    if country and not re.fullmatch(r"[A-Z]{2}", country):
        country = ""
    return {
        "ok": True,
        "ip": ip,
        "country": country,
        "country_name": country_name or country,
    }


def _epoch(value: Any) -> float:
    if value is None or value == "":
        return 0.0
    if isinstance(value, (int, float)):
        return float(value / 1000 if value > 1e11 else value)
    text = _s(value)
    if not text:
        return 0.0
    try:
        return datetime.fromisoformat(text.replace("Z", "+00:00")).timestamp()
    except Exception:
        return 0.0


def _record_identity(record: dict[str, Any]) -> tuple[str, str]:
    """Return a stable de-dup key: account_id wins, email is fallback."""
    account_id = _s(record.get("account_id"))
    if account_id:
        return ("account_id", account_id.lower())
    email = _norm_email(record.get("email"))
    if email:
        return ("email", email)
    access = _s(record.get("access_token"))
    if access:
        return ("access_token", access[:64])
    return ("anonymous", _s(record.get("registered_at")) or _utc_now_iso())


def _sqlite_path(path: Path) -> Path | None:
    """Return the production DB path; custom paths intentionally stay JSON.

    Callers may hold either the legacy logical JSON path or the resolved
    production SQLite path.  Both must enter the SQLite store directly; an
    explicit database path must never fall through to JSON readers/writers.
    """
    try:
        resolved = Path(path).resolve()
        if resolved == Path(ACCOUNTS_DB_FILE).resolve():
            return Path(ACCOUNTS_DB_FILE)
        if resolved == Path(ACCOUNTS_FILE).resolve():
            return Path(ACCOUNTS_DB_FILE)
    except OSError:
        pass
    return None


def using_postgres(path: Path = ACCOUNTS_FILE) -> bool:
    """True only for the production account store after explicit cutover."""
    return (
        os.environ.get("ACCOUNT_STORE_BACKEND", "sqlite").strip().lower() == "postgres"
        and _sqlite_path(Path(path)) is not None
    )


def open_account_readonly(path: Path = ACCOUNTS_DB_FILE):
    """Read the selected account backend without falling back to stale SQLite."""
    if using_postgres(path):
        from common.postgres_compat import connect

        return connect()
    db_path = _sqlite_path(Path(path)) or Path(path)
    return sqlite3.connect(db_path.resolve().as_uri() + "?mode=ro", uri=True, timeout=30.0)


def _ordered_record(record: dict[str, Any]) -> dict[str, Any]:
    record = dict(record)
    record.pop("plan_type_override", None)
    ordered: dict[str, Any] = {}
    for key in _FIELD_ORDER:
        if key in record:
            ordered[key] = record[key]
    for key in sorted(k for k in record if k not in ordered):
        ordered[key] = record[key]
    return ordered


def _merge_record(old: dict[str, Any], new: dict[str, Any]) -> dict[str, Any]:
    """Merge two records for the same account without dropping useful fields.

    New non-empty values replace old values. Empty new values never erase old
    data. ``registered_at`` is treated as the latest successful registration
    timestamp; ``updated_at`` records this upsert operation.
    """
    merged = dict(old)
    for key, value in new.items():
        if key in _CLEARABLE_FIELDS or _truthy(value) or not _truthy(merged.get(key)):
            merged[key] = value
    # A health/login operation can finish with a snapshot taken before a
    # concurrent export. Its account update must not roll export history back.
    if _s(old.get("exported_at")):
        old_count = _export_count(old.get("export_count"))
        new_count = _export_count(new.get("export_count"))
        if old_count > new_count or (
            old_count == new_count
            and _epoch(old.get("exported_at")) >= _epoch(new.get("exported_at"))
        ):
            for field in ("exported_at", "export_format", "export_count"):
                if field in old:
                    merged[field] = old[field]
    if (
        new.get("health_status") == "registration_incomplete"
        and normalized_health_status(merged) == "registration_incomplete"
    ):
        # Remove the invalid timestamp produced by checking a signup checkpoint
        # without credentials; retain real invalid history for other accounts.
        merged["last_invalid_at"] = ""

    old_ts = _epoch(old.get("registered_at"))
    new_ts = _epoch(new.get("registered_at"))
    if old_ts and new_ts:
        merged["registered_at"] = old.get("registered_at") if old_ts >= new_ts else new.get("registered_at")
    elif old.get("registered_at") and not new.get("registered_at"):
        merged["registered_at"] = old.get("registered_at")
    else:
        merged["registered_at"] = new.get("registered_at") or old.get("registered_at") or _utc_now_iso()

    merged["updated_at"] = _utc_now_iso()
    return _ordered_record(merged)


@contextmanager
def _file_lock(path: Path, *, timeout: float = 5.0):
    """Exclusive flock with timeout so a stuck writer cannot freeze the panel."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with _ACCOUNT_STORE_LOCK:
        lock_path = path.with_suffix(path.suffix + ".lock")
        with lock_path.open("a+", encoding="utf-8") as lock_file:
            if fcntl is not None:
                deadline = time.monotonic() + max(0.2, float(timeout))
                while True:
                    try:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        if time.monotonic() >= deadline:
                            raise TimeoutError(f"account store lock timeout: {path}")
                        time.sleep(0.05)
            try:
                yield
            finally:
                if fcntl is not None:
                    try:
                        fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
                    except Exception:
                        pass



def _backup_corrupt(path: Path) -> None:
    if not path.is_file():
        return
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    bad_path = path.with_name(f"{path.stem}.bad-{stamp}{path.suffix}")
    try:
        path.replace(bad_path)
    except Exception:
        pass


def _read_unlocked(path: Path) -> list[dict[str, Any]]:
    if not path.is_file():
        return []
    # Never run JSON-corruption recovery against a SQLite database. Passing a
    # production .sqlite3 path to a JSON helper is a caller error; renaming the
    # healthy database to ``bad-*`` would make the service create a small new
    # store from legacy JSON and temporarily hide the real account inventory.
    try:
        with path.open("rb") as handle:
            if handle.read(16) == b"SQLite format 3\x00":
                raise ValueError(
                    f"refusing to read SQLite database as JSON: {path}"
                )
    except ValueError:
        raise
    except OSError:
        return []
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        _backup_corrupt(path)
        return []
    if not isinstance(data, list):
        _backup_corrupt(path)
        return []
    return [_ordered_record(item) for item in data if isinstance(item, dict)]


def _snapshot_stamp(path: Path) -> tuple[int, int, int]:
    try:
        stat = path.stat()
        return stat.st_ino, stat.st_mtime_ns, stat.st_size
    except OSError:
        return 0, 0, 0


def _cached_snapshot(path: Path) -> list[dict[str, Any]] | None:
    key = path.absolute()
    stamp = _snapshot_stamp(path)
    with _ACCOUNT_SNAPSHOT_LOCK:
        cached = _ACCOUNT_SNAPSHOT_CACHE.get(key)
        if cached is None or cached[0] != stamp:
            return None
        return [dict(item) for item in cached[1]]


def _cache_snapshot(
    path: Path,
    records: Iterable[dict[str, Any]],
    *,
    stamp: tuple[int, int, int] | None = None,
) -> None:
    prepared = [dict(item) for item in records if isinstance(item, dict)]
    with _ACCOUNT_SNAPSHOT_LOCK:
        _ACCOUNT_SNAPSHOT_CACHE[path.absolute()] = (stamp or _snapshot_stamp(path), prepared)


def release_account_store_caches() -> int:
    """Drop only reconstructible in-memory snapshots; never touch account files."""
    with _ACCOUNT_SNAPSHOT_LOCK:
        rows = sum(len(item[1]) for item in _ACCOUNT_SNAPSHOT_CACHE.values())
        _ACCOUNT_SNAPSHOT_CACHE.clear()
        return rows


def _canonical_snapshot(path: Path) -> list[dict[str, Any]]:
    cached = _cached_snapshot(path)
    return cached if cached is not None else normalize_accounts(_read_unlocked(path))


def _write_unlocked(path: Path, records: Iterable[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    prepared = list(records)
    payload = json.dumps(prepared, indent=2, ensure_ascii=False) + "\n"
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
        text=True,
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(payload)
            handle.flush()
            os.fsync(handle.fileno())
        Path(tmp_name).replace(path)
        _cache_snapshot(path, prepared)
    finally:
        try:
            Path(tmp_name).unlink(missing_ok=True)
        except Exception:
            pass


def normalize_accounts(records: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """De-duplicate and sort records newest first.

    Records may arrive partially populated: one write may only know email, a
    later token refresh may only know account_id, and a third write may contain
    both.  When that bridge record appears we must merge the two existing
    canonical groups instead of only linking future records.
    """
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    aliases: dict[tuple[str, str], tuple[str, str]] = {}

    for raw in records:
        if not isinstance(raw, dict):
            continue
        rec = _ordered_record(raw)
        key = _record_identity(rec)
        email_key = ("email", _norm_email(rec.get("email"))) if _norm_email(rec.get("email")) else None
        account_key = ("account_id", _s(rec.get("account_id")).lower()) if _s(rec.get("account_id")) else None
        identity_keys = [k for k in (key, email_key, account_key) if k is not None]

        existing_canonicals: list[tuple[str, str]] = []
        for ident in identity_keys:
            canonical = aliases.get(ident)
            if canonical and canonical not in existing_canonicals:
                existing_canonicals.append(canonical)

        canonical = existing_canonicals[0] if existing_canonicals else key

        # A bridge record can connect two groups that were previously separate
        # (e.g. account_id-only and email-only).  Fold all existing groups into
        # the selected canonical before merging the new record.
        for other in existing_canonicals[1:]:
            if other == canonical:
                continue
            other_record = by_key.pop(other, None)
            if other_record is not None:
                base = by_key.get(canonical)
                by_key[canonical] = (
                    _merge_record(other_record, base) if base else _ordered_record(other_record)
                )
            for alias_key, alias_value in list(aliases.items()):
                if alias_value == other:
                    aliases[alias_key] = canonical

        existing = by_key.get(canonical)
        by_key[canonical] = _merge_record(existing, rec) if existing else _ordered_record(rec)

        # Link future records that only have email/account_id to the same account.
        for ident in identity_keys:
            aliases[ident] = canonical

    return sorted(
        (_ordered_record(item) for item in by_key.values()),
        key=lambda item: (_epoch(item.get("registered_at")), _norm_email(item.get("email"))),
        reverse=True,
    )


def _connect_sqlite(path: Path) -> sqlite3.Connection:
    path.parent.mkdir(parents=True, exist_ok=True)
    # Streaming responses may resume their generator on another AnyIO worker.
    # Each connection still has one consumer, but it must not be pinned to the
    # thread that produced the first chunk.
    connection = sqlite3.connect(str(path), timeout=30.0, check_same_thread=False)
    try:
        _initialize_sqlite_connection(connection, path)
    except BaseException:
        connection.close()
        raise
    return connection


def _initialize_sqlite_connection(connection: sqlite3.Connection, path: Path) -> None:
    try:
        os.chmod(path, 0o600)
    except OSError:
        pass
    connection.execute("PRAGMA busy_timeout=30000")
    connection.execute("PRAGMA synchronous=NORMAL")
    schema_key = (str(path.resolve()), path.stat().st_ino)
    if schema_key not in _SQLITE_SCHEMA_READY:
        with _SQLITE_SCHEMA_LOCK:
            if schema_key not in _SQLITE_SCHEMA_READY:
                connection.execute("PRAGMA journal_mode=WAL")
                connection.executescript(
                    """
                    CREATE TABLE IF NOT EXISTS accounts (
                        canonical_key TEXT PRIMARY KEY,
                        email TEXT NOT NULL DEFAULT '',
                        base_email TEXT NOT NULL DEFAULT '',
                        account_id TEXT NOT NULL DEFAULT '',
                        group_id TEXT NOT NULL DEFAULT '',
                        health_status TEXT NOT NULL DEFAULT '',
                        registration_state TEXT NOT NULL DEFAULT 'complete',
                        recovery_disposition TEXT NOT NULL DEFAULT '',
                        recovery_next_attempt_at REAL NOT NULL DEFAULT 0,
                        has_password INTEGER NOT NULL DEFAULT 0,
                        has_totp INTEGER NOT NULL DEFAULT 0,
                        has_access_token INTEGER NOT NULL DEFAULT 0,
                        metric_elapsed_seconds REAL,
                        metric_traffic_bytes REAL,
                        metric_complete INTEGER NOT NULL DEFAULT 0,
                        registered_epoch REAL NOT NULL DEFAULT 0,
                        updated_epoch REAL NOT NULL DEFAULT 0,
                        payload TEXT NOT NULL,
                        public_payload TEXT NOT NULL
                    );
                    CREATE INDEX IF NOT EXISTS idx_accounts_email
                        ON accounts(email) WHERE email <> '';
                    CREATE INDEX IF NOT EXISTS idx_accounts_account_id
                        ON accounts(account_id) WHERE account_id <> '';
                    CREATE INDEX IF NOT EXISTS idx_accounts_group
                        ON accounts(group_id);
                    CREATE INDEX IF NOT EXISTS idx_accounts_registered
                        ON accounts(registered_epoch DESC, email DESC);
                    CREATE INDEX IF NOT EXISTS idx_accounts_health
                        ON accounts(health_status);
                    CREATE TABLE IF NOT EXISTS account_meta (
                        name TEXT PRIMARY KEY,
                        value TEXT NOT NULL
                    );
                    """
                )
                # Older installations predate the lightweight recovery columns.
                # Keep the large private payload opaque during normal reads and
                # materialize only the three scheduler fields needed to find the
                # small pending subset.
                columns = {
                    str(row[1])
                    for row in connection.execute("PRAGMA table_info(accounts)")
                }
                added_columns: set[str] = set()
                for name, declaration in (
                    ("base_email", "TEXT NOT NULL DEFAULT ''"),
                    ("registration_state", "TEXT NOT NULL DEFAULT 'complete'"),
                    ("recovery_disposition", "TEXT NOT NULL DEFAULT ''"),
                    ("recovery_next_attempt_at", "REAL NOT NULL DEFAULT 0"),
                    ("has_password", "INTEGER NOT NULL DEFAULT 0"),
                    ("has_totp", "INTEGER NOT NULL DEFAULT 0"),
                    ("has_access_token", "INTEGER NOT NULL DEFAULT 0"),
                    ("metric_elapsed_seconds", "REAL"),
                    ("metric_traffic_bytes", "REAL"),
                    ("metric_complete", "INTEGER NOT NULL DEFAULT 0"),
                ):
                    if name not in columns:
                        connection.execute(
                            f"ALTER TABLE accounts ADD COLUMN {name} {declaration}"
                        )
                        added_columns.add(name)
                if added_columns & {
                    "registration_state", "recovery_disposition",
                    "recovery_next_attempt_at",
                }:
                    connection.execute(
                        """
                        UPDATE accounts
                           SET registration_state = lower(trim(COALESCE(
                                   json_extract(public_payload, '$.registration_state'),
                                   'complete'
                               ))),
                               recovery_disposition = lower(trim(COALESCE(
                                   json_extract(public_payload, '$.recovery_disposition'),
                                   ''
                               ))),
                               recovery_next_attempt_at = COALESCE(
                                   CAST(json_extract(payload, '$.recovery_next_attempt_at') AS REAL),
                                   0
                               )
                        """
                    )
                if "base_email" in added_columns:
                    connection.execute(
                        """
                        UPDATE accounts
                           SET base_email = CASE
                               WHEN instr(email, '+') > 0
                                AND instr(email, '@') > instr(email, '+')
                               THEN substr(email, 1, instr(email, '+') - 1)
                                    || substr(email, instr(email, '@'))
                               ELSE email
                           END
                        """
                    )
                if added_columns & {
                    "has_password", "has_totp", "has_access_token",
                    "metric_elapsed_seconds", "metric_traffic_bytes",
                    "metric_complete",
                }:
                    connection.execute(
                        """
                        UPDATE accounts
                           SET has_password = CASE WHEN length(trim(COALESCE(
                                   json_extract(payload, '$.password'), ''
                               ))) > 0 THEN 1 ELSE 0 END,
                               has_totp = CASE WHEN length(trim(COALESCE(
                                   json_extract(payload, '$.totp_secret'), ''
                               ))) > 0 THEN 1 ELSE 0 END,
                               has_access_token = CASE WHEN COALESCE(
                                   json_extract(public_payload, '$.has_access_token'), 0
                               ) THEN 1 ELSE 0 END,
                               metric_elapsed_seconds = CAST(json_extract(
                                   public_payload, '$.registration_metrics.elapsed_seconds'
                               ) AS REAL),
                               metric_traffic_bytes = CAST(json_extract(
                                   public_payload, '$.registration_metrics.total_bytes'
                               ) AS REAL),
                               metric_complete = CASE WHEN COALESCE(json_extract(
                                   public_payload, '$.registration_metrics.complete'
                               ), 0) THEN 1 ELSE 0 END
                        """
                    )
                connection.executescript(
                    """
                    CREATE INDEX IF NOT EXISTS idx_accounts_base_email
                        ON accounts(base_email) WHERE base_email <> '';
                    CREATE INDEX IF NOT EXISTS idx_accounts_registration_state
                        ON accounts(registration_state);
                    CREATE INDEX IF NOT EXISTS idx_accounts_recovery_schedule
                        ON accounts(registration_state, recovery_disposition, recovery_next_attempt_at);
                    CREATE INDEX IF NOT EXISTS idx_accounts_recovery_pending_due
                        ON accounts(recovery_next_attempt_at, registered_epoch DESC, email, canonical_key)
                        WHERE registration_state IN ('registration_incomplete', 'security_pending')
                          AND recovery_disposition IN ('', 'recycle_pending');
                    CREATE INDEX IF NOT EXISTS idx_accounts_group_registered
                        ON accounts(group_id, registered_epoch DESC, email DESC, canonical_key);
                    CREATE INDEX IF NOT EXISTS idx_accounts_health_registered
                        ON accounts(health_status, registered_epoch DESC, email DESC, canonical_key);
                    CREATE INDEX IF NOT EXISTS idx_accounts_registration_registered
                        ON accounts(registration_state, recovery_disposition, registered_epoch DESC, email DESC, canonical_key);
                    CREATE INDEX IF NOT EXISTS idx_accounts_security_ready
                        ON accounts(registration_state, has_password, has_totp);
                    CREATE INDEX IF NOT EXISTS idx_accounts_metric_elapsed
                        ON accounts(metric_elapsed_seconds)
                        WHERE registration_state = 'complete' AND metric_elapsed_seconds IS NOT NULL;
                    CREATE INDEX IF NOT EXISTS idx_accounts_metric_traffic
                        ON accounts(metric_traffic_bytes)
                        WHERE registration_state = 'complete' AND metric_complete = 1
                          AND metric_traffic_bytes IS NOT NULL;
                    """
                )
                # The FREE library computes filter facets on every explicit
                # query. Reading plan and offer flags from JSON in the large
                # account table makes even an empty filter take seconds.
                # VIRTUAL columns only change schema metadata; this partial
                # index stores their values without rewriting private rows.
                extended_columns = {
                    str(row[1])
                    for row in connection.execute("PRAGMA table_xinfo(accounts)")
                }
                if "offer_bucket" not in extended_columns:
                    connection.execute(
                        "ALTER TABLE accounts ADD COLUMN offer_bucket TEXT "
                        f"GENERATED ALWAYS AS ({_PANEL_OFFER_SQL}) VIRTUAL"
                    )
                if "is_plus" not in extended_columns:
                    connection.execute(
                        "ALTER TABLE accounts ADD COLUMN is_plus INTEGER "
                        "GENERATED ALWAYS AS (CASE WHEN "
                        "lower(COALESCE(json_extract(public_payload, '$.plan_type'), '')) "
                        "LIKE '%plus%' THEN 1 ELSE 0 END) VIRTUAL"
                    )
                facet_index_sql = (
                    "CREATE INDEX IF NOT EXISTS idx_accounts_free_facets ON accounts "
                    "(offer_bucket, registered_epoch DESC, email DESC, canonical_key, "
                    "health_status, registration_state, recovery_disposition, "
                    "group_id, account_id) "
                    "WHERE is_plus = 0 AND recovery_disposition <> 'recycled'"
                )
                existing_indexes = {
                    str(row[1]) for row in connection.execute("PRAGMA index_list(accounts)")
                }
                if "idx_accounts_free_facets" in existing_indexes:
                    facet_columns = [
                        (str(row[2]), int(row[3])) for row in connection.execute(
                            "PRAGMA index_xinfo('idx_accounts_free_facets')"
                        ) if int(row[5]) == 1
                    ]
                    if facet_columns[:4] != [
                        ("offer_bucket", 0), ("registered_epoch", 1),
                        ("email", 1), ("canonical_key", 0),
                    ]:
                        # Rebuild atomically so a failed upgrade leaves the
                        # older, still-correct index usable by the app.
                        connection.execute("SAVEPOINT facet_index_upgrade")
                        try:
                            connection.execute("DROP INDEX idx_accounts_free_facets")
                            connection.execute(facet_index_sql)
                            connection.execute("RELEASE SAVEPOINT facet_index_upgrade")
                        except BaseException:
                            connection.execute("ROLLBACK TO SAVEPOINT facet_index_upgrade")
                            connection.execute("RELEASE SAVEPOINT facet_index_upgrade")
                            raise
                else:
                    connection.execute(facet_index_sql)
                connection.execute(
                    "CREATE INDEX IF NOT EXISTS idx_accounts_free_binary_country "
                    f"ON accounts ({_PANEL_EXIT_COUNTRY_SQL}) "
                    "WHERE is_plus = 0 AND recovery_disposition <> 'recycled'"
                )
                _SQLITE_SCHEMA_READY.add(schema_key)


def _meta_value(connection: sqlite3.Connection, name: str) -> str:
    row = connection.execute(
        "SELECT value FROM account_meta WHERE name = ?", (name,)
    ).fetchone()
    return str(row[0]) if row else ""


def _bump_revision(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        INSERT INTO account_meta(name, value) VALUES ('revision', '1')
        ON CONFLICT(name) DO UPDATE SET value = CAST(account_meta.value AS INTEGER) + 1
        """
    )


def _decode_payload(value: Any) -> dict[str, Any] | None:
    try:
        record = json.loads(str(value))
    except Exception:
        return None
    return _ordered_record(record) if isinstance(record, dict) else None


def _store_sqlite_record(connection: sqlite3.Connection, record: dict[str, Any]) -> dict[str, Any]:
    prepared = _ordered_record(record)
    public = account_public_view(prepared)
    metrics = public.get("registration_metrics")
    metrics = metrics if isinstance(metrics, dict) else {}
    connection.execute(
        """
        INSERT INTO accounts(
            canonical_key, email, base_email, account_id, group_id, health_status,
            registration_state, recovery_disposition, recovery_next_attempt_at,
            has_password, has_totp, has_access_token,
            metric_elapsed_seconds, metric_traffic_bytes, metric_complete,
            registered_epoch, updated_epoch, payload, public_payload
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(canonical_key) DO UPDATE SET
            email=excluded.email,
            base_email=excluded.base_email,
            account_id=excluded.account_id,
            group_id=excluded.group_id,
            health_status=excluded.health_status,
            registration_state=excluded.registration_state,
            recovery_disposition=excluded.recovery_disposition,
            recovery_next_attempt_at=excluded.recovery_next_attempt_at,
            has_password=excluded.has_password,
            has_totp=excluded.has_totp,
            has_access_token=excluded.has_access_token,
            metric_elapsed_seconds=excluded.metric_elapsed_seconds,
            metric_traffic_bytes=excluded.metric_traffic_bytes,
            metric_complete=excluded.metric_complete,
            registered_epoch=excluded.registered_epoch,
            updated_epoch=excluded.updated_epoch,
            payload=excluded.payload,
            public_payload=excluded.public_payload
        """,
        (
            account_delete_key(prepared),
            _norm_email(prepared.get("email")),
            _base_email(prepared.get("email")),
            _s(prepared.get("account_id")).lower(),
            _s(prepared.get("group_id")),
            _s(public.get("health_status")).lower(),
            _s(public.get("registration_state") or "complete").lower(),
            _s(public.get("recovery_disposition")).lower(),
            float(prepared.get("recovery_next_attempt_at") or 0),
            int(bool(public.get("has_password"))),
            int(bool(public.get("has_totp"))),
            int(bool(public.get("has_access_token"))),
            metrics.get("elapsed_seconds"),
            metrics.get("total_bytes"),
            int(metrics.get("complete") is True),
            _epoch(prepared.get("registered_at")),
            _epoch(prepared.get("updated_at")) or time.time(),
            json.dumps(prepared, ensure_ascii=False, separators=(",", ":")),
            json.dumps(public, ensure_ascii=False, separators=(",", ":")),
        ),
    )
    return prepared


def _update_sqlite_group_records(
    connection: sqlite3.Connection,
    target_group_id: str,
    where_sql: str,
    params: Iterable[Any],
) -> int:
    """Update indexed and JSON group fields together in one SQL statement."""
    target = _s(target_group_id)
    now_iso = _utc_now_iso()
    cursor = connection.execute(
        f"""
        UPDATE accounts
           SET group_id = ?,
               updated_epoch = ?,
               payload = json_set(
                   payload,
                   '$.group_id', ?,
                   '$.updated_at', ?
               ),
               public_payload = json_set(
                   public_payload,
                   '$.group_id', ?,
                   '$.updated_at', ?
               )
         WHERE {where_sql}
        """,
        (
            target,
            time.time(),
            target,
            now_iso,
            target,
            now_iso,
            *params,
        ),
    )
    return max(0, int(cursor.rowcount or 0))


def _replace_sqlite_records(
    connection: sqlite3.Connection,
    records: Iterable[dict[str, Any]],
) -> list[dict[str, Any]]:
    normalized = normalize_accounts(records)
    connection.execute("DELETE FROM accounts")
    for record in normalized:
        _store_sqlite_record(connection, record)
    return normalized


def _ensure_sqlite(path: Path) -> tuple[Path, sqlite3.Connection] | None:
    db_path = _sqlite_path(path)
    if db_path is None:
        return None
    if os.environ.get("ACCOUNT_STORE_BACKEND", "sqlite").strip().lower() == "postgres":
        # The explicit production SQLite path is a legacy caller identity, not
        # permission to read or write that file after PostgreSQL cutover.
        from common.postgres_compat import connect

        return db_path, connect()
    try:
        explicit_db_path = Path(path).resolve() == Path(db_path).resolve()
    except OSError:
        explicit_db_path = False
    connection = _connect_sqlite(db_path)
    if _meta_value(connection, "json_migrated") == "1":
        return db_path, connection

    # The JSON lock also coordinates first migration with an older running
    # process that may still be writing the legacy file before restart.
    with _file_lock(Path(path), timeout=120.0):
        try:
            connection.execute("BEGIN IMMEDIATE")
            if _meta_value(connection, "json_migrated") != "1":
                # An explicit SQLite path is already the source of truth.  It
                # must never be handed to the legacy JSON migration reader.
                if not explicit_db_path:
                    _replace_sqlite_records(connection, _read_unlocked(Path(path)))
                connection.execute(
                    "INSERT INTO account_meta(name, value) VALUES ('json_migrated', '1') "
                    "ON CONFLICT(name) DO UPDATE SET value='1'"
                )
                connection.execute(
                    "INSERT INTO account_meta(name, value) VALUES ('migrated_at', ?) "
                    "ON CONFLICT(name) DO UPDATE SET value=excluded.value",
                    (_utc_now_iso(),),
                )
                _bump_revision(connection)
            connection.commit()
        except Exception:
            connection.rollback()
            connection.close()
            raise
    return db_path, connection


def _sqlite_rows(connection: sqlite3.Connection) -> list[dict[str, Any]]:
    rows = connection.execute(
        "SELECT payload FROM accounts "
        "ORDER BY registered_epoch DESC, email DESC, canonical_key"
    ).fetchall()
    return [record for row in rows if (record := _decode_payload(row[0])) is not None]


def _matching_sqlite_rows(
    connection: sqlite3.Connection,
    record: dict[str, Any],
) -> list[tuple[str, dict[str, Any]]]:
    clauses = ["canonical_key = ?"]
    params: list[Any] = [account_delete_key(record)]
    email = _norm_email(record.get("email"))
    account_id = _s(record.get("account_id")).lower()
    if email:
        clauses.append("email = ?")
        params.append(email)
    if account_id:
        clauses.append("account_id = ?")
        params.append(account_id)
    rows = connection.execute(
        f"SELECT canonical_key, payload FROM accounts WHERE {' OR '.join(clauses)}"
        + (" FOR UPDATE" if getattr(connection, "is_postgres", False) else ""),
        params,
    ).fetchall()
    result: list[tuple[str, dict[str, Any]]] = []
    for key, payload in rows:
        decoded = _decode_payload(payload)
        if decoded is not None:
            result.append((str(key), decoded))
    return result


def _upsert_sqlite_record(
    connection: sqlite3.Connection,
    prepared: dict[str, Any],
) -> dict[str, Any]:
    if getattr(connection, "is_postgres", False):
        _lock_postgres_account_identities(connection, [prepared])
    matches = _matching_sqlite_rows(connection, prepared)
    normalized = normalize_accounts([*(item for _, item in matches), prepared])
    if matches:
        connection.executemany(
            "DELETE FROM accounts WHERE canonical_key = ?",
            ((key,) for key, _ in matches),
        )
    for record in normalized:
        _store_sqlite_record(connection, record)

    email = _norm_email(prepared.get("email"))
    account_id = _s(prepared.get("account_id")).lower()
    for record in normalized:
        if account_id and _s(record.get("account_id")).lower() == account_id:
            return record
        if email and _norm_email(record.get("email")) == email:
            return record
        if _record_identity(record) == _record_identity(prepared):
            return record
    return normalized[0] if normalized else prepared


def _lock_postgres_account_identities(connection: Any, records: Iterable[dict[str, Any]]) -> None:
    """Serialize updates to the same identity while unrelated rows can write concurrently."""
    identities: set[str] = set()
    for record in records:
        identities.add(account_delete_key(record))
        if email := _norm_email(record.get("email")):
            identities.add("email:" + email)
        if account_id := _s(record.get("account_id")).lower():
            identities.add("account_id:" + account_id)
    for identity in sorted(identities):
        connection.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", (identity,))


def account_registration_index(
    emails: Iterable[str], path: Path = ACCOUNTS_FILE,
) -> dict[str, bool]:
    """Return existence and incomplete status without loading session payloads."""
    wanted = sorted({_norm_email(email) for email in emails if _norm_email(email)})
    if not wanted:
        return {}
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        selected = set(wanted)
        return {_norm_email(row.get("email")): is_registration_incomplete(row)
                for row in load_accounts(path) if _norm_email(row.get("email")) in selected}
    _, connection = sqlite_store
    state = "lower(trim(COALESCE(json_extract(payload, '$.registration_state'), '')))"
    auth_fields = ('access_token', 'session_token', 'refresh_token', 'account_id', 'session.accessToken', 'session.access_token')
    has_auth = " OR ".join(f"length(trim(COALESCE(json_extract(payload, '$.{field}'), ''))) > 0" for field in auth_fields)
    result = {}
    try:
        for offset in range(0, len(wanted), 400):
            batch = wanted[offset:offset + 400]
            query = (f"SELECT email, ({state} = 'registration_incomplete' OR ({state} = 'security_pending' AND NOT ({has_auth}))) "
                     f"FROM accounts WHERE email IN ({','.join('?' for _ in batch)})")
            result.update({_norm_email(email): bool(incomplete) for email, incomplete in connection.execute(query, batch)})
        return result
    finally:
        connection.close()


def load_accounts(path: Path = ACCOUNTS_FILE) -> list[dict[str, Any]]:
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            return _sqlite_rows(connection)
        finally:
            connection.close()
    # Writers build a complete temporary file and atomically replace ``path``.
    # Reading the current snapshot therefore never observes a partial write and
    # does not need to wait behind registration or maintenance writers.
    cached = _cached_snapshot(path)
    if cached is not None:
        return cached
    before = _snapshot_stamp(path)
    records = _canonical_snapshot(path)
    after = _snapshot_stamp(path)
    if before == after:
        _cache_snapshot(path, records, stamp=after)
    return records


def upsert_account_record(record: dict[str, Any], path: Path = ACCOUNTS_FILE) -> dict[str, Any]:
    if not isinstance(record, dict):
        raise TypeError("account record must be a dict")
    prepared = _ordered_record(dict(record))
    prepared.setdefault("registered_at", _utc_now_iso())

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            saved = _upsert_sqlite_record(connection, prepared)
            _bump_revision(connection)
            connection.commit()
            return saved
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    with _file_lock(path):
        records = _canonical_snapshot(path)
        records.append(prepared)
        normalized = normalize_accounts(records)
        _write_unlocked(path, normalized)
        key = _record_identity(prepared)
        for item in normalized:
            if _record_identity(item) == key:
                return item
        return prepared


def upsert_account_records(
    records: Iterable[dict[str, Any]],
    path: Path = ACCOUNTS_FILE,
    *,
    include_records: bool = True,
) -> list[dict[str, Any]]:
    """Merge a batch with one locked read/normalize/write cycle.

    Large background jobs can set ``include_records=False`` so a compact write
    does not decode and return the entire production account database.
    """
    prepared: list[dict[str, Any]] = []
    for record in records:
        if not isinstance(record, dict):
            raise TypeError("account record must be a dict")
        item = _ordered_record(dict(record))
        item.setdefault("registered_at", _utc_now_iso())
        prepared.append(item)
    if not prepared:
        return []

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            if getattr(connection, "is_postgres", False):
                _lock_postgres_account_identities(connection, prepared)
            for item in prepared:
                _upsert_sqlite_record(connection, item)
            _bump_revision(connection)
            connection.commit()
            return _sqlite_rows(connection) if include_records else prepared
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    # Large account records include nested session payloads. A batch rewrite can
    # legitimately take longer than the short timeout used by interactive writes.
    with _file_lock(path, timeout=30.0):
        normalized = normalize_accounts([*_canonical_snapshot(path), *prepared])
        _write_unlocked(path, normalized)
        return normalized if include_records else prepared


def compact_account_file(path: Path = ACCOUNTS_FILE) -> int:
    """Rewrite the store in canonical form and return the final record count."""
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        db_path, connection = sqlite_store
        try:
            count = int(connection.execute("SELECT COUNT(*) FROM accounts").fetchone()[0])
            connection.execute("PRAGMA optimize")
        finally:
            connection.close()
        if os.environ.get("ACCOUNT_STORE_BACKEND", "sqlite").strip().lower() == "postgres":
            return count
        vacuum = sqlite3.connect(str(db_path), timeout=30.0)
        try:
            vacuum.execute("PRAGMA busy_timeout=30000")
            vacuum.execute("VACUUM")
        finally:
            vacuum.close()
        return count
    with _file_lock(path):
        normalized = _canonical_snapshot(path)
        _write_unlocked(path, normalized)
        return len(normalized)


def account_delete_key(record: dict[str, Any]) -> str:
    kind, value = _record_identity(record)
    return f"{kind}:{value}"


def load_account_records_by_keys(
    keys: Iterable[str],
    path: Path = ACCOUNTS_FILE,
) -> dict[str, dict[str, Any]]:
    """Load only explicitly requested full account records, keyed by identity."""
    wanted = tuple(
        dict.fromkeys(str(key or "").strip() for key in keys if str(key or "").strip())
    )
    if not wanted:
        return {}

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            found: dict[str, dict[str, Any]] = {}
            for start in range(0, len(wanted), 500):
                chunk = wanted[start : start + 500]
                placeholders = ",".join("?" for _ in chunk)
                rows = connection.execute(
                    f"SELECT canonical_key, payload FROM accounts "
                    f"WHERE canonical_key IN ({placeholders})",
                    chunk,
                ).fetchall()
                for key, payload in rows:
                    record = _decode_payload(payload)
                    if record is not None:
                        found[str(key)] = record
            return found
        finally:
            connection.close()

    wanted_set = set(wanted)
    return {
        key: record
        for record in load_accounts(path)
        if (key := account_delete_key(record)) in wanted_set
    }


def delete_account_records(
    keys: Iterable[str], *, delete_all: bool = False, include_records: bool = True,
    path: Path = ACCOUNTS_FILE,
) -> tuple[int, list[dict[str, Any]]]:
    """Delete records by public delete_key and return (removed, remaining).

    Bounded API deletes do not need a full private-record snapshot after the
    transaction, so callers may disable that expensive return value.
    """
    wanted = {str(k or "").strip() for k in keys if str(k or "").strip()}
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            before = connection.total_changes
            if delete_all:
                connection.execute("DELETE FROM accounts")
            elif wanted:
                connection.executemany(
                    "DELETE FROM accounts WHERE canonical_key = ?",
                    ((key,) for key in wanted),
                )
            removed = connection.total_changes - before
            if removed:
                _bump_revision(connection)
            connection.commit()
            return removed, _sqlite_rows(connection) if include_records else []
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
    with _file_lock(path):
        records = _canonical_snapshot(path)
        if delete_all:
            removed = len(records)
            remaining: list[dict[str, Any]] = []
        else:
            remaining = [r for r in records if account_delete_key(r) not in wanted]
            removed = len(records) - len(remaining)
        if removed:
            _write_unlocked(path, remaining)
        return removed, remaining if include_records else []


def assign_account_group(
    keys: Iterable[str],
    group_id: str,
    *,
    delete_all: bool = False,
    include_records: bool = True,
    path: Path = ACCOUNTS_FILE,
) -> tuple[int, list[dict[str, Any]]]:
    """Assign selected account records to one group."""
    wanted = {str(k or "").strip() for k in keys if str(k or "").strip()}
    target = str(group_id or "").strip()
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            changed = 0
            if delete_all:
                changed = _update_sqlite_group_records(
                    connection,
                    target,
                    "group_id <> ?",
                    (target,),
                )
            elif wanted:
                wanted_list = tuple(wanted)
                for start in range(0, len(wanted_list), 500):
                    chunk = wanted_list[start : start + 500]
                    placeholders = ",".join("?" for _ in chunk)
                    changed += _update_sqlite_group_records(
                        connection,
                        target,
                        f"canonical_key IN ({placeholders}) AND group_id <> ?",
                        (*chunk, target),
                    )
            if changed:
                _bump_revision(connection)
            connection.commit()
            return changed, _sqlite_rows(connection) if include_records else []
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
    with _file_lock(path):
        records = _canonical_snapshot(path)
        changed = 0
        for record in records:
            if delete_all or account_delete_key(record) in wanted:
                if _s(record.get("group_id")) != target:
                    record["group_id"] = target
                    record["updated_at"] = _utc_now_iso()
                    changed += 1
        normalized = normalize_accounts(records) if changed else records
        if changed:
            _write_unlocked(path, normalized)
        return changed, normalized if include_records else []


def reassign_account_group(
    source_group_id: str,
    target_group_id: str,
    *,
    path: Path = ACCOUNTS_FILE,
) -> int:
    """Move every account in one group without materializing the full store."""
    source = _s(source_group_id)
    target = _s(target_group_id)
    if not target:
        raise ValueError("目标分组不能为空")
    if source == target:
        return 0

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            changed = _update_sqlite_group_records(
                connection,
                target,
                "group_id = ?",
                (source,),
            )
            if changed:
                _bump_revision(connection)
            connection.commit()
            return changed
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    with _file_lock(path):
        records = _canonical_snapshot(path)
        changed = 0
        now_iso = _utc_now_iso()
        for record in records:
            if _s(record.get("group_id")) != source:
                continue
            record["group_id"] = target
            record["updated_at"] = now_iso
            changed += 1
        if changed:
            _write_unlocked(path, records)
        return changed


def update_account_records(
    keys: Iterable[str],
    fields: dict[str, Any],
    *,
    path: Path = ACCOUNTS_FILE,
    require_all: bool = False,
) -> tuple[int, list[dict[str, Any]]]:
    """Apply operational metadata to selected account records."""
    wanted = {str(key or "").strip() for key in keys if str(key or "").strip()}
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            if wanted:
                placeholders = ",".join("?" for _ in wanted)
                rows = connection.execute(
                    f"SELECT payload FROM accounts WHERE canonical_key IN ({placeholders})"
                    + (" FOR UPDATE" if getattr(connection, "is_postgres", False) else ""),
                    tuple(wanted),
                ).fetchall()
            else:
                rows = []
            if require_all and len(rows) != len(wanted):
                raise KeyError("account selection changed")
            changed = 0
            for row in rows:
                record = _decode_payload(row[0])
                if record is None:
                    continue
                record.update({str(field): value for field, value in fields.items()})
                record["updated_at"] = _utc_now_iso()
                _store_sqlite_record(connection, record)
                changed += 1
            if changed:
                _bump_revision(connection)
            connection.commit()
            return changed, _sqlite_rows(connection)
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
    with _file_lock(path):
        records = _canonical_snapshot(path)
        if require_all and not wanted.issubset({account_delete_key(record) for record in records}):
            raise KeyError("account selection changed")
        changed = 0
        for record in records:
            if account_delete_key(record) not in wanted:
                continue
            for field, value in fields.items():
                record[str(field)] = value
            record["updated_at"] = _utc_now_iso()
            changed += 1
        normalized = normalize_accounts(records)
        _write_unlocked(path, normalized)
        return changed, normalized


def update_account_record_fields(
    updates: dict[str, dict[str, Any]],
    *,
    path: Path = ACCOUNTS_FILE,
    require_all: bool = False,
    include_records: bool = False,
) -> tuple[int, list[dict[str, Any]]]:
    """Apply distinct field maps to many account rows in one atomic rewrite."""
    wanted = {str(key): value for key, value in updates.items() if str(key) and isinstance(value, dict)}
    if not wanted:
        return 0, load_accounts(path) if include_records else []
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            placeholders = ",".join("?" for _ in wanted)
            rows = connection.execute(
                f"SELECT canonical_key, payload FROM accounts WHERE canonical_key IN ({placeholders})"
                + (" FOR UPDATE" if getattr(connection, "is_postgres", False) else ""),
                tuple(wanted),
            ).fetchall()
            if require_all and len(rows) != len(wanted):
                raise KeyError("account selection changed")
            changed = 0
            for key, payload in rows:
                record = _decode_payload(payload)
                fields = wanted.get(str(key))
                if record is None and require_all:
                    raise KeyError("account selection changed")
                if record is None or not fields:
                    continue
                record.update(fields)
                record["updated_at"] = _utc_now_iso()
                _store_sqlite_record(connection, record)
                changed += 1
            if changed:
                _bump_revision(connection)
            connection.commit()
            return changed, _sqlite_rows(connection) if include_records else []
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()
    with _file_lock(path, timeout=30.0):
        records = _canonical_snapshot(path)
        if require_all and not set(wanted).issubset({account_delete_key(record) for record in records}):
            raise KeyError("account selection changed")
        changed = 0
        for record in records:
            fields = wanted.get(account_delete_key(record))
            if not fields:
                continue
            record.update(fields)
            record["updated_at"] = _utc_now_iso()
            changed += 1
        normalized = normalize_accounts(records)
        _write_unlocked(path, normalized)
        return changed, normalized if include_records else []


def load_account_offer_candidates(
    *,
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
    path: Path = ACCOUNTS_FILE,
    limit: int = 100_000,
) -> list[dict[str, Any]]:
    """Load a bounded, lightweight work list for a filtered offer check.

    The detector loads each account's private record only when its batch is
    dispatched.  Keeping tokens and JSON payloads out of the initial work
    list avoids decoding the same records twice and holding them for the
    entire job.
    """
    max_rows = max(1, min(100_000, int(limit or 100_000)))
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        records = (
            row for row in load_accounts(path)
            if _record_matches_account_filter(
                row, q=q, status=status,
                registration_status=registration_status,
                registered_age=registered_age, registered_date=registered_date,
                offer_status=offer_status,
                exit_country=exit_country,
                group=group,
                exclude_plus=exclude_plus,
            )
        )
        result = []
        for record in records:
            if not _s(record.get("access_token")) and not (
                _s(record.get("password")) and _s(record.get("totp_secret"))
            ):
                continue
            result.append({
                "key": account_delete_key(record),
                "email": _norm_email(record.get("email")),
            })
            if len(result) >= max_rows:
                break
        return result
    _, connection = sqlite_store
    try:
        connection.execute("PRAGMA query_only=ON")
        where_sql, params = _sqlite_account_filter(
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status,
            exit_country=exit_country,
            group=group,
            exclude_plus=exclude_plus,
        )
        rows = connection.execute(
            f"SELECT canonical_key, email FROM accounts WHERE {where_sql} "
            "AND (has_access_token = 1 OR (has_password = 1 AND has_totp = 1)) "
            "ORDER BY canonical_key LIMIT ?",
            [*params, max_rows],
        )
        return [{"key": key, "email": email} for key, email in rows]
    finally:
        connection.close()


def iter_account_offer_records(
    path: Path = ACCOUNTS_FILE, *, batch_size: int = 500,
    status: str = "", registration_status: str = "",
    registered_age: str = "", registered_date: str = "",
    offer_status: str = "", exit_country: str = "",
) -> Iterable[tuple[str, dict[str, Any], float]]:
    """Read a filtered confirmed-offer shortlist without scanning private rows."""
    size = max(1, min(1000, int(batch_size)))
    last_key = ""
    while True:
        store = _ensure_sqlite(Path(path))
        if store is None:
            for record in load_accounts(path):
                public = account_public_view(record)
                if (_panel_offer(public) == "eligible"
                        and not _is_plus_plan(public.get("plan_type"))
                        and _s(public.get("recovery_disposition")) != "recycled"
                        and _record_matches_account_filter(
                            record, status=status,
                            registration_status=registration_status,
                            registered_age=registered_age,
                            registered_date=registered_date,
                            offer_status=offer_status,
                            exit_country=exit_country,
                            exclude_plus=True,
                        )):
                    yield account_delete_key(record), record, _epoch(record.get("registered_at"))
            return
        _, connection = store
        try:
            where_sql, params = _sqlite_account_filter(
                status=status,
                registration_status=registration_status,
                registered_age=registered_age,
                registered_date=registered_date,
                offer_status=offer_status,
                exit_country=exit_country,
                exclude_plus=True,
            )
            rows = connection.execute(
                "SELECT canonical_key, payload, registered_epoch FROM accounts "
                f"WHERE {where_sql} AND offer_bucket = 'eligible' AND canonical_key > ? "
                "ORDER BY canonical_key LIMIT ?",
                [*params, last_key, size],
            ).fetchall()
        finally:
            connection.close()
        if not rows:
            return
        last_key = str(rows[-1][0])
        for key, payload, registered_epoch in rows:
            record = _decode_payload(payload)
            if record is not None:
                yield str(key), record, float(registered_epoch or 0)


def iter_account_plus_public_rows(
    path: Path = ACCOUNTS_FILE, *, batch_size: int = 500,
) -> Iterable[tuple[str, str, dict[str, Any]]]:
    """Yield public account index rows for the standalone PLUS library."""
    size = max(1, min(1000, int(batch_size)))
    last_key = ""
    while True:
        store = _ensure_sqlite(Path(path))
        if store is None:
            for record in load_accounts(path):
                public = account_public_view(record)
                if _is_plus_plan(public.get("plan_type")):
                    yield account_delete_key(record), _norm_email(record.get("email")), public
            return
        _, connection = store
        try:
            rows = connection.execute(
                "SELECT canonical_key, email, public_payload FROM accounts "
                "WHERE is_plus = 1 AND canonical_key > ? "
                "ORDER BY canonical_key LIMIT ?",
                (last_key, size),
            ).fetchall()
        finally:
            connection.close()
        if not rows:
            return
        last_key = str(rows[-1][0])
        for key, email, payload in rows:
            try:
                public = json.loads(str(payload))
            except (TypeError, ValueError):
                continue
            if isinstance(public, dict):
                yield str(key), _norm_email(email), public


def _export_count(value: Any) -> int:
    try:
        return max(0, int(value or 0))
    except (TypeError, ValueError, OverflowError):
        return 0


def _public_percentage(value: Any) -> float | None:
    if value is None or isinstance(value, bool) or value == "":
        return None
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return round(max(0.0, min(100.0, number)), 2)


def mark_account_records_exported(
    keys: Iterable[str],
    export_format: str,
    *,
    path: Path = ACCOUNTS_FILE,
    exported_at: str | None = None,
) -> int:
    """Record successful exports against current rows without replacing them.

    Callers supply only keys included in the generated file. Counts are
    incremented while holding the same write transaction as the row update.
    """
    wanted = {str(key or "").strip() for key in keys if str(key or "").strip()}
    if not wanted:
        return 0
    # A registration/health update can add an Account ID between generating
    # the file and recording its export, replacing an email canonical key.
    emails = {
        email for key in wanted if key.startswith("email:")
        if (email := _norm_email(key[len("email:"):]))
    }
    kind = _s(export_format)
    if not kind:
        raise ValueError("export_format is required")
    now = _s(exported_at) or _utc_now_iso()

    def mark(record: dict[str, Any]) -> None:
        record.update(
            exported_at=now,
            export_format=kind,
            export_count=_export_count(record.get("export_count")) + 1,
            updated_at=_utc_now_iso(),
        )

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is not None:
        _, connection = sqlite_store
        try:
            connection.execute("BEGIN IMMEDIATE")
            changed = 0
            seen: set[str] = set()
            # Stay below the parameter limit of older SQLite runtimes.
            for column, selected in (("canonical_key", sorted(wanted)), ("email", sorted(emails))):
                for start in range(0, len(selected), 900):
                    batch = selected[start:start + 900]
                    placeholders = ",".join("?" for _ in batch)
                    rows = connection.execute(
                        f"SELECT canonical_key, payload FROM accounts WHERE {column} IN ({placeholders})"
                        + (" FOR UPDATE" if getattr(connection, "is_postgres", False) else ""),
                        tuple(batch),
                    ).fetchall()
                    for canonical_key, payload in rows:
                        if str(canonical_key) in seen:
                            continue
                        record = _decode_payload(payload)
                        if record is None:
                            continue
                        mark(record)
                        _store_sqlite_record(connection, record)
                        seen.add(str(canonical_key))
                        changed += 1
            if changed:
                _bump_revision(connection)
            connection.commit()
            return changed
        except Exception:
            connection.rollback()
            raise
        finally:
            connection.close()

    with _file_lock(path, timeout=30.0):
        records = _canonical_snapshot(path)
        changed = 0
        for record in records:
            if account_delete_key(record) in wanted or _norm_email(record.get("email")) in emails:
                mark(record)
                changed += 1
        if changed:
            _write_unlocked(path, records)
        return changed


def _mask_account_secret(value: Any) -> str:
    text = _s(value)
    if not text:
        return ""
    if len(text) <= 4:
        return "••••"
    return f"{text[:2]}••••{text[-2:]}"


def _public_security_error(record: dict[str, Any]) -> str:
    text = _s(record.get("security_completion_error"))
    for key in ("password", "totp_secret", "access_token", "session_token", "refresh_token", "id_token"):
        value = _s(record.get(key))
        if value:
            text = text.replace(value, "[凭据已隐藏]")
    return re.sub(r"https?://[^\s\"<>]+", "[链接已隐藏]", text)[:500]


def _public_plan_check_error(record: dict[str, Any]) -> str:
    text = _s(record.get("plan_check_error"))
    for key in (
        "password", "totp_secret", "access_token", "session_token",
        "refresh_token", "id_token",
    ):
        value = _s(record.get(key))
        if value:
            text = text.replace(value, "[凭据已隐藏]")
    return re.sub(r"https?://[^\s\"<>]+", "[链接已隐藏]", text)[:300]


REGISTRATION_COMPLETION_HINT = (
    "注册资料或登录会话未完成，请点击「补全缺失安全字段」继续补全原邮箱的注册、会话及安全信息。"
)


def is_registration_incomplete(record: dict[str, Any]) -> bool:
    state = _s(record.get("registration_state")).lower()
    if state == "registration_incomplete":
        return True
    session = record.get("session") if isinstance(record.get("session"), dict) else {}
    return state == "security_pending" and not any(
        _s(value) for value in (
            record.get("access_token"), record.get("session_token"),
            record.get("refresh_token"), record.get("account_id"),
            session.get("accessToken"), session.get("access_token"),
        )
    )


def _is_account_deactivated(record: dict[str, Any]) -> bool:
    return (
        record.get("is_deactivated") is True
        or _s(record.get("reauth_blocked_reason")).lower() == "account_deactivated"
        or "account_deactivated" in _s(record.get("health_error")).lower()
        or _s(record.get("trial_eligibility_reason")).lower() == "account_deactivated"
        or _s(record.get("status")) == "已封号"
    )


def normalized_health_status(record: dict[str, Any]) -> str:
    """Normalize signup checkpoints and legacy token-rejection states."""
    status = _s(record.get("health_status")).lower()
    error = _s(record.get("health_error")).lower()
    deactivated = _is_account_deactivated(record)
    if is_registration_incomplete(record) and not deactivated:
        return "registration_incomplete"
    token = _s(record.get("access_token"))
    try:
        segment = token.split(".")[1]
        segment += "=" * (-len(segment) % 4)
        expires_at = int(json.loads(base64.urlsafe_b64decode(segment)).get("exp") or 0)
    except Exception:
        expires_at = 0
    if (
        status == "invalid"
        and expires_at > 0
        and expires_at <= int(time.time())
        and ("token invalidated" in error or "oauth_refresh_http_401" in error)
    ):
        return "reauth_required"
    if "oauth_refresh_http_401" in error:
        return "invalid"
    return status


def account_public_view(record: dict[str, Any]) -> dict[str, Any]:
    """Return a panel-safe account row without raw tokens or raw password."""
    password = _s(record.get("password"))
    totp_secret = _s(record.get("totp_secret"))
    source_type = _s(record.get("source_type")).lower()
    registration_method = _s(record.get("registration_method")).lower()
    browser_type = _s(record.get("browser_type")).lower()
    health_status = normalized_health_status(record)
    registration_state = _s(record.get("registration_state") or "complete").lower()
    session = record.get("session") if isinstance(record.get("session"), dict) else {}
    has_access_token = bool(
        _s(record.get("access_token"))
        or _s(session.get("accessToken"))
        or _s(session.get("access_token"))
    )
    has_session_token = bool(_s(record.get("session_token")))
    incomplete_registration = is_registration_incomplete(record)
    is_deactivated = _is_account_deactivated(record)
    reauth_available = (
        bool(_norm_email(record.get("email")))
        and health_status in {"invalid", "error", "reauth_required"}
        and not is_deactivated
        and not incomplete_registration
    )
    display_status = "已封号" if is_deactivated else record.get("status")
    if not is_deactivated and health_status in {"invalid", "error", "reauth_required"}:
        display_status = "异常"
    if incomplete_registration and not is_deactivated:
        display_status = "注册未完成/待验证"
    security_repair_available = (
        bool(_norm_email(record.get("email")))
        and (incomplete_registration or not password or not totp_secret)
        and not is_deactivated
    )
    # Records created before these fields existed still carry an unambiguous
    # registration source. The exact legacy browser provider was not stored.
    if not registration_method:
        if source_type == "fingerprint_browser":
            registration_method = "browser"
        elif source_type in {"web", "microsoft"}:
            registration_method = "protocol"
    trial_status = _s(record.get("trial_eligibility_status"))
    trial_campaign = _s(record.get("trial_eligibility_campaign_id"))
    trial_checked_at = _s(record.get("trial_eligibility_checked_at"))
    trial_reason = _s(record.get("trial_eligibility_reason"))
    trial_method = _s(record.get("trial_eligibility_method"))
    # Legacy rows may have stored a known half-price campaign as ineligible.
    # An unrelated campaign is not evidence of a half-price Plus offer.
    if trial_status == "ineligible" and _is_half_price_campaign(trial_campaign):
        trial_status = "discount"
    trial_label = _s(record.get("trial_eligibility_label"))
    if trial_status == "discount":
        trial_label = "发现优惠活动（未核验）"
    try:
        sms_price = max(0.0, float(record.get("sms_price") or 0))
    except (TypeError, ValueError):
        sms_price = 0.0
    return _normalize_trial_public_view({
        "delete_key": account_delete_key(record),
        "email": record.get("email"),
        "has_password": bool(password),
        "password_masked": _mask_account_secret(password),
        "mfa_enabled": bool(record.get("mfa_enabled")) or (bool(totp_secret) and not record.get("mfa_enrollment_pending")),
        "mfa_enrollment_pending": bool(record.get("mfa_enrollment_pending")),
        "has_totp": bool(totp_secret),
        "totp_secret_masked": _mask_account_secret(totp_secret),
        "mfa_factor_type": _s(record.get("mfa_factor_type")),
        "security_repair_available": security_repair_available,
        "registration_profile_required": registration_profile_required(record),
        "registration_identity_required": record.get("registration_identity_required") is True,
        "identity_recovery_attempts": _export_count(record.get("identity_recovery_attempts")),
        "secondary_recovery_attempts": _export_count(record.get("secondary_recovery_attempts")),
        "recovery_disposition": _s(record.get("recovery_disposition")),
        "recovered_from_history": record.get("recovered_from_history") is True,
        "remote_account_created": record.get("remote_account_created") is True,
        "has_registration_profile": has_registration_profile(record),
        "has_confirmed_registration_profile": has_registration_profile(record) and isinstance(record.get("registration_profile"), dict) and record["registration_profile"].get("confirmed") is True and record["registration_profile"].get("source") != "generated_test",
        "plan_type": _s(record.get("plan_type") or "free").lower(),
        "plan_checked_at": _s(record.get("plan_checked_at")),
        "plan_check_error": _public_plan_check_error(record),
        "plan_check_elapsed_seconds": record.get("plan_check_elapsed_seconds"),
        "codex_5h_remaining_percent": _public_percentage(
            record.get("codex_5h_remaining_percent"),
        ),
        "codex_5h_reset_at": _s(record.get("codex_5h_reset_at")),
        "codex_7d_remaining_percent": _public_percentage(
            record.get("codex_7d_remaining_percent"),
        ),
        "codex_7d_reset_at": _s(record.get("codex_7d_reset_at")),
        "codex_usage_checked_at": _s(record.get("codex_usage_checked_at")),
        "codex_usage_error": _s(record.get("codex_usage_error"))[:160],
        "account_id": record.get("account_id"),
        "proxy": record.get("proxy"),
        "network_exit": _public_network_exit(record.get("network_exit")),
        "registration_method": registration_method,
        "registration_metrics": public_registration_metrics(record.get("registration_metrics")),
        "sms_provider": _s(record.get("sms_provider")),
        "sms_country": _s(record.get("sms_country")),
        "sms_country_name": _s(record.get("sms_country_name")),
        "sms_price": sms_price,
        "sms_currency": _s(record.get("sms_currency")),
        "sms_service": _s(record.get("sms_service")),
        "sms_verified_at": _s(record.get("sms_verified_at")),
        "phone_verified": record.get("phone_verified") is True
            or _s(record.get("phone_verification_status")).lower() == "verified",
        "phone_verification_status": _s(record.get("phone_verification_status")),
        "registration_trace_file": _s(record.get("registration_trace_file")),
        "registration_state": "registration_incomplete" if incomplete_registration else registration_state,
        "registration_state_label": {
            "security_pending": "待补全安全字段",
            "complete": "已完成",
            "registration_incomplete": "注册未完成/待验证",
        }.get("registration_incomplete" if incomplete_registration else registration_state, registration_state),
        "registration_recovery_kind": _s(record.get("registration_recovery_kind")),
        "security_completion_error": _public_security_error(record),
        "browser_type": browser_type,
        "group_id": _s(record.get("group_id")),
        "registered_at": record.get("registered_at"),
        "updated_at": record.get("updated_at"),
        "exported_at": _s(record.get("exported_at")),
        "export_format": _s(record.get("export_format")),
        "export_count": _export_count(record.get("export_count")),
        "last_invalid_at": "" if incomplete_registration and not is_deactivated else record.get("last_invalid_at"),
        "has_access_token": has_access_token,
        "has_refresh_token": bool(record.get("refresh_token")),
        "has_session_token": has_session_token,
        "source_type": record.get("source_type"),
        "status": display_status,
        "health_status": health_status,
        "health_check_available": not incomplete_registration,
        "health_check_hint": REGISTRATION_COMPLETION_HINT if incomplete_registration else (
            "代理连接失败，本次检测未完成，请重试测活。" if _s(record.get("health_probe_error")) else ""
        ),
        "is_deactivated": is_deactivated,
        "reauth_available": reauth_available,
        "health_checked_at": record.get("health_checked_at"),
        "health_error": record.get("health_error") if health_status in {"error", "invalid", "reauth_required"} else "",
        "trial_eligibility_status": trial_status or "pending",
        "trial_eligibility_label": trial_label or "待检测",
        "trial_eligibility_checked_at": trial_checked_at,
        "trial_eligibility_reason": trial_reason,
        "trial_eligibility_campaign_id": trial_campaign,
        "trial_eligibility_method": trial_method,
        "trial_eligibility_proxy_mode": _s(record.get("trial_eligibility_proxy_mode")) or "direct",
        "trial_eligibility_has_promotion": bool(record.get("trial_eligibility_has_promotion")),
        "trial_eligibility_promotion_count": int(record.get("trial_eligibility_promotion_count") or 0),
        "trial_eligibility_error": _s(record.get("trial_eligibility_error")) if _s(record.get("trial_eligibility_status")) in {"error", "invalid"} else "",
        "quota": record.get("quota"),
        "image_quota_unknown": bool(record.get("image_quota_unknown")),
        "restore_at": record.get("restore_at"),
        "c2a_upload_status": record.get("c2a_upload_status"),
        "c2a_uploaded_at": record.get("c2a_uploaded_at"),
        "c2a_upload_error": record.get("c2a_upload_error"),
    })


def _normalize_trial_public_view(item: dict[str, Any]) -> dict[str, Any]:
    """Derive workflow fields on legacy public rows without rewriting storage."""
    status = _s(item.get("trial_eligibility_status")).lower()
    campaign = _s(item.get("trial_eligibility_campaign_id"))
    if status == "ineligible" and _is_half_price_campaign(campaign):
        item["trial_eligibility_status"] = "discount"
        status = "discount"
    elif status == "ineligible" and campaign and campaign != "plus-1-month-free":
        # Existing production databases have a generated offer column whose
        # legacy expression treats any non-free campaign as half-price.  The
        # public payload must not carry unrelated IDs into that expression;
        # keep the original campaign in the private record for audit.
        item["trial_eligibility_campaign_id"] = ""
        campaign = ""
    # The account panel intentionally exposes only four offer buckets.  Any
    # historical, failed, disabled, active-subscription, or missing-AT state
    # is a fresh ``pending`` item until it is classified as one of the three
    # explicit offer results.
    if status not in {"eligible", "discount", "ineligible"}:
        status = "pending"
    item["trial_eligibility_status"] = status
    labels = {
        "eligible": "0元",
        "discount": "半价",
        "ineligible": "无优惠",
        "pending": "待检测",
    }
    item["trial_eligibility_label"] = labels[status]
    item["trial_eligibility_has_trial_campaign"] = campaign == "plus-1-month-free" or (status == "eligible" and not campaign)
    item["trial_eligibility_claimability"] = "unverified"
    item["trial_eligibility_verified"] = False
    if "trial_eligibility_has_promotion" not in item:
        item["trial_eligibility_has_promotion"] = bool(campaign)
    if "trial_eligibility_promotion_count" not in item:
        item["trial_eligibility_promotion_count"] = 1 if campaign else 0
    item["exported_at"] = _s(item.get("exported_at"))
    item["export_format"] = _s(item.get("export_format"))
    item["export_count"] = _export_count(item.get("export_count"))
    item["is_exported"] = bool(item["exported_at"])
    item["export_status"] = "exported" if item["is_exported"] else "unrecorded"
    item["export_status_label"] = "已导出" if item["is_exported"] else "未记录导出"
    item["is_deactivated"] = _is_account_deactivated(item)
    if item["is_deactivated"]:
        item["status"] = "已封号"
        item["health_status"] = "invalid"
        item["reauth_available"] = False
        item["security_repair_available"] = False
    status = _s(item.get("trial_eligibility_status")).lower()
    if item["is_deactivated"]:
        stage = "dead"
    elif _s(item.get("registration_state")).lower() == "registration_incomplete":
        stage = "unregistered"
    elif item["is_exported"]:
        stage = "exported"
    elif status in {"eligible", "discount"}:
        stage = "offer"
    elif status == "ineligible":
        stage = "no_offer"
    else:
        stage = "registered"
    item["lifecycle_stage"] = stage
    item["lifecycle_stage_label"] = {
        "unregistered": "未注册", "registered": "已注册", "offer": "有优惠",
        "no_offer": "无优惠", "exported": "已导出", "dead": "已挂掉",
    }[stage]
    return item


_PUBLIC_VIEW_SELECT = (
    "SELECT public_payload, "
    "json_extract(payload, '$.password'), "
    "json_extract(payload, '$.totp_secret'), "
    "json_extract(payload, '$.registration_state'), "
    "json_extract(payload, '$.access_token'), "
    "json_extract(payload, '$.session.accessToken'), "
    "json_extract(payload, '$.session.access_token'), "
    "json_extract(payload, '$.session_token'), "
    "json_extract(payload, '$.account_id'), "
    "json_extract(payload, '$.refresh_token'), "
    "json_extract(payload, '$.registration_profile_required'), "
    "json_extract(payload, '$.registration_profile'), "
    "json_extract(payload, '$.security_completion_error'), "
    "json_extract(payload, '$.health_error'), "
    "json_extract(payload, '$.last_reauth_error'), "
    "json_extract(payload, '$.exported_at'), "
    "json_extract(payload, '$.export_format'), "
    "json_extract(payload, '$.export_count'), "
    "json_extract(payload, '$.reauth_blocked_reason'), "
    "json_extract(payload, '$.remote_account_created') "
    "FROM accounts"
)


def _load_sqlite_public_views(
    connection: sqlite3.Connection,
    *,
    where_sql: str = "",
    params: Iterable[Any] = (),
    limit: int | None = None,
    offset: int = 0,
    prefer_free_facets: bool = False,
) -> list[dict[str, Any]]:
    """Decode only selected panel rows; private session payloads stay in SQLite."""
    values = list(params)
    start = max(0, int(offset))
    if where_sql and limit is not None:
        # Select page identities before reading private JSON.  SQLite may
        # otherwise read thousands of large payloads just to sort a filtered
        # page of 50 accounts.  Keep both statements on one read snapshot.
        started_read = not connection.in_transaction
        if started_read:
            connection.execute("BEGIN")
        try:
            hint = " INDEXED BY idx_accounts_free_facets" if prefer_free_facets else ""
            selected = [
                int(row[0]) for row in connection.execute(
                    f"SELECT rowid FROM accounts{hint} WHERE {where_sql} "
                    "ORDER BY registered_epoch DESC, email DESC, canonical_key "
                    "LIMIT ? OFFSET ?",
                    [*values, max(0, int(limit)), start],
                )
            ]
            if not selected:
                rows = []
            else:
                placeholders = ",".join("?" for _ in selected)
                row_sql = (
                    "SELECT rowid, " + _PUBLIC_VIEW_SELECT[len("SELECT ") :]
                    + f" WHERE rowid IN ({placeholders})"
                )
                by_rowid = {
                    int(row[0]): row[1:]
                    for row in connection.execute(row_sql, selected)
                }
                rows = [by_rowid[rowid] for rowid in selected if rowid in by_rowid]
        finally:
            if started_read:
                connection.rollback()
    else:
        sql = _PUBLIC_VIEW_SELECT
        if where_sql:
            sql += f" WHERE {where_sql}"
        sql += " ORDER BY registered_epoch DESC, email DESC, canonical_key"
        if limit is not None:
            sql += " LIMIT ? OFFSET ?"
            values.extend((max(0, int(limit)), start))
        elif start:
            sql += " LIMIT -1 OFFSET ?"
            values.append(start)
        rows = connection.execute(sql, values)
    result: list[dict[str, Any]] = []
    for row in rows:
        try:
            item = json.loads(str(row[0]))
        except Exception:
            continue
        if not isinstance(item, dict):
            continue
        item["remote_account_created"] = row[19] == 1
        item["exported_at"] = _s(row[15])
        item["export_format"] = _s(row[16])
        item["export_count"] = _export_count(row[17])
        item["is_deactivated"] = _is_account_deactivated({
            **item, "health_error": row[13], "reauth_blocked_reason": row[18],
        })
        try:
            profile = json.loads(row[11]) if row[11] else None
        except (TypeError, ValueError):
            profile = None
        profile_record = {
            "registration_profile_required": row[10] == 1,
            "registration_profile": profile,
            "security_completion_error": row[12],
            "health_error": row[13],
            "last_reauth_error": row[14],
        }
        item["registration_profile_required"] = registration_profile_required(profile_record)
        item["has_registration_profile"] = has_registration_profile(profile_record)
        item["has_confirmed_registration_profile"] = has_registration_profile(profile_record) and isinstance(profile, dict) and profile.get("confirmed") is True and profile.get("source") != "generated_test"
        # Cached public rows from older versions must not expose input.
        item.pop("registration_profile", None)
        state = _s(row[3] or "complete").lower()
        has_auth_state = any(_s(value) for value in row[4:10])
        incomplete_registration = state == "registration_incomplete" or (
            state == "security_pending" and not has_auth_state
        )
        item["health_check_available"] = not incomplete_registration
        item.pop("registration_resume_available", None)
        missing_security_field = not _s(row[1]) or not _s(row[2])
        item["security_repair_available"] = (
            bool(_norm_email(item.get("email")))
            and (incomplete_registration or missing_security_field)
            and not item.get("is_deactivated")
        )
        if incomplete_registration:
            item["registration_state"] = "registration_incomplete"
            item["registration_state_label"] = "注册未完成/待验证"
            item["health_check_hint"] = REGISTRATION_COMPLETION_HINT
            item["reauth_available"] = False
            if not item.get("is_deactivated"):
                item["health_status"] = "registration_incomplete"
                item["status"] = "注册未完成/待验证"
                item["health_error"] = ""
                item["last_invalid_at"] = ""
        else:
            item["registration_state"] = state
            item["registration_state_label"] = {
                "security_pending": "待补全安全字段",
                "complete": "已完成",
            }.get(state, state)
        result.append(_normalize_trial_public_view(item))
    return result


def load_account_public_views(
    limit: int | None = None,
    path: Path = ACCOUNTS_FILE,
    offset: int = 0,
) -> list[dict[str, Any]]:
    """Load panel-safe rows without decoding full session/cookie payloads."""
    start = max(0, int(offset))
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        records = load_accounts(path)
        stop = None if limit is None else start + max(0, int(limit))
        selected = records[start:stop]
        return [_normalize_trial_public_view(account_public_view(record)) for record in selected]

    _, connection = sqlite_store
    try:
        return _load_sqlite_public_views(
            connection, limit=limit, offset=start,
        )
    finally:
        connection.close()


_PANEL_HEALTH_STATES = (
    "alive", "limited", "invalid", "reauth_required",
    "registration_incomplete", "error", "unknown",
)
_PANEL_OFFER_STATES = (
    "eligible", "discount", "ineligible", "pending",
)
_PANEL_OBSERVED_EXIT_COUNTRY_SQL = (
    "NULLIF(upper(json_extract(public_payload, '$.network_exit.country')), '')"
)
_PANEL_EXIT_COUNTRY_SQL = (
    "CASE WHEN COALESCE("
    f"{_PANEL_OBSERVED_EXIT_COUNTRY_SQL}, "
    "CASE WHEN upper(COALESCE(json_extract(public_payload, '$.proxy'), '')) "
    "LIKE '%-RES-IN-%' THEN 'IN' ELSE '' END"
    ") = 'IN' THEN 'IN' ELSE 'PH' END"
)
_HALF_PRICE_CAMPAIGN_IDS = frozenset({
    "plus-half-price",  # legacy rows
    "plus-1-month-50-pct-off",
    "plus-2-months-50-pct-off",
    "plus-3-months-50-pct-off",
})


def _is_half_price_campaign(value: Any) -> bool:
    return _s(value).lower() in _HALF_PRICE_CAMPAIGN_IDS
REGISTERED_OLDER_THAN_THREE_DAYS = "older_than_3d"
REGISTERED_AGE_SECONDS = 3 * 24 * 60 * 60
SHANGHAI_TIMEZONE = timezone(timedelta(hours=8))


def _registered_date_bounds(value: Any) -> tuple[float, float] | None:
    """Return the selected Shanghai calendar day's epoch interval."""
    text = _s(value)
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
        return None
    try:
        local_midnight = datetime.strptime(text, "%Y-%m-%d").replace(
            tzinfo=SHANGHAI_TIMEZONE,
        )
    except ValueError:
        return None
    start = local_midnight.timestamp()
    return start, start + 24 * 60 * 60

_PANEL_OFFER_SQL = (
    "CASE "
    "WHEN lower(trim(COALESCE(json_extract(public_payload, '$.trial_eligibility_status'), ''))) = 'ineligible' "
    "AND lower(trim(COALESCE(json_extract(public_payload, '$.trial_eligibility_campaign_id'), ''))) IN ("
    "'plus-half-price','plus-1-month-50-pct-off',"
    "'plus-2-months-50-pct-off','plus-3-months-50-pct-off') "
    "THEN 'discount' "
    "WHEN lower(trim(COALESCE(json_extract(public_payload, '$.trial_eligibility_status'), ''))) IN ("
    "'eligible','discount','ineligible'"
    ") THEN lower(trim(json_extract(public_payload, '$.trial_eligibility_status'))) "
    "ELSE 'pending' END"
)


def _panel_health(value: Any) -> str:
    status = _s(value).lower()
    return status if status in _PANEL_HEALTH_STATES else "unknown"


def _panel_offer(record: dict[str, Any]) -> str:
    status = _s(record.get("trial_eligibility_status")).lower()
    campaign = _s(record.get("trial_eligibility_campaign_id"))
    if status == "ineligible" and _is_half_price_campaign(campaign):
        status = "discount"
    if status in {"eligible", "discount", "ineligible"}:
        return status
    return "pending"


def _panel_exit_country(record: dict[str, Any]) -> str:
    network_exit = record.get("network_exit")
    code = _s(
        network_exit.get("country")
        if isinstance(network_exit, dict) and network_exit.get("ok") is True else ""
    ).upper()
    if re.fullmatch(r"[A-Z]{2}", code):
        return "IN" if code == "IN" else "PH"
    configured = country_code_from_proxy(record.get("proxy"))
    return "IN" if configured == "IN" else "PH"


def _normalize_exit_country_filter(value: Any) -> str:
    selected = _s(value).upper()
    if not selected:
        return ""
    if selected == "UNKNOWN":
        return "unknown"
    if not re.fullmatch(r"[A-Z]{2}", selected):
        raise ValueError("出口国家筛选值无效")
    return selected


def _registration_bucket(record: dict[str, Any]) -> str:
    if _s(record.get("registration_state") or "complete").lower() == "complete":
        return "complete"
    return "recycled" if _s(record.get("recovery_disposition")).lower() == "recycled" else "pending"


def _is_plus_plan(value: Any) -> bool:
    """Use the same tolerant PLUS classification as the PLUS inventory."""
    normalized = re.sub(r"[^a-z0-9]+", "", _s(value).lower())
    return "plus" in normalized


def _filter_public_rows(
    rows: Iterable[dict[str, Any]],
    *,
    q: str = "",
    group: str = "",
    exclude_plus: bool = False,
) -> list[dict[str, Any]]:
    search_kind, search_value = _account_search_spec(q)
    exact_emails = set(search_value) if search_kind == "emails" else set()
    keyword = str(search_value) if search_kind == "substring" else ""
    selected = []
    for row in rows:
        if exclude_plus and _is_plus_plan(row.get("plan_type")):
            continue
        if exact_emails and _norm_email(row.get("email")) not in exact_emails:
            continue
        if keyword and keyword not in _s(row.get("email")).lower() and keyword not in _s(row.get("account_id")).lower():
            continue
        group_id = _s(row.get("group_id"))
        if group == "ungrouped" and group_id:
            continue
        if group and group != "ungrouped" and group_id != group:
            continue
        selected.append(row)
    return selected


ACCOUNT_SEARCH_MAX_EMAILS = 500


def _account_search_spec(value: Any) -> tuple[str, tuple[str, ...] | str]:
    """Normalize one substring or a newline-separated exact-email batch."""
    text = str(value or "").strip()
    if not text:
        return "", ""
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    if len(lines) > 1:
        emails: list[str] = []
        seen: set[str] = set()
        for line in lines:
            email = _norm_email(line.split("----", 1)[0].strip())
            if not re.fullmatch(r"[^@\s]+@[^@\s]+", email):
                raise ValueError("批量搜索必须每行填写一个完整邮箱")
            if email in seen:
                continue
            seen.add(email)
            emails.append(email)
            if len(emails) > ACCOUNT_SEARCH_MAX_EMAILS:
                raise ValueError(f"批量搜索一次最多 {ACCOUNT_SEARCH_MAX_EMAILS} 个邮箱")
        return "emails", tuple(emails)

    credential_line = "----" in lines[0]
    single = _norm_email(lines[0].split("----", 1)[0].strip())
    if credential_line and not re.fullmatch(r"[^@\s]+@[^@\s]+", single):
        raise ValueError("搜索内容必须以完整邮箱开头")
    if re.fullmatch(r"[^@\s]+@[^@\s]+", single):
        return "emails", (single,)
    return "substring", lines[0].lower()


def _sqlite_keyword_predicate(
    q: str,
) -> tuple[str, list[Any]]:
    """Build a search predicate that keeps exact email lookup index-backed.

    A single full email and a newline-separated batch use ``email =``/``IN``
    and therefore ``idx_accounts_email``.  Only deliberately partial text
    falls back to the legacy contains search.
    """
    kind, value = _account_search_spec(q)
    if not kind:
        return "", []
    if kind == "emails":
        emails = list(value)
        if len(emails) == 1:
            # The production email index is partial (``WHERE email <> ''``).
            # Repeat its predicate so SQLite can prove it applies; without
            # this explicit term it chooses a full account-table scan even for
            # ``email = ?``.
            return "email <> '' AND email = ?", emails
        return f"email <> '' AND email IN ({','.join('?' for _ in emails)})", emails
    keyword = str(value)
    escaped = keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
    return "(email LIKE ? ESCAPE '\\' OR account_id LIKE ? ESCAPE '\\')", [
        f"%{escaped}%", f"%{escaped}%",
    ]


def query_account_public_page(
    *,
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
    page: int = 1,
    page_size: int = 25,
    path: Path = ACCOUNTS_FILE,
) -> dict[str, Any]:
    """Return one filtered panel page plus counts without loading every account."""
    requested_registration = _s(registration_status).lower()
    if requested_registration == "automatic_pending":
        requested_registration = "pending"
    if requested_registration not in {"complete", "pending", "recycled"}:
        requested_registration = ""
    requested_health = _s(status).lower()
    if requested_health not in _PANEL_HEALTH_STATES:
        requested_health = ""
    requested_age = _s(registered_age).lower()
    if requested_age != REGISTERED_OLDER_THAN_THREE_DAYS:
        requested_age = ""
    requested_date = _s(registered_date)
    registered_date_bounds = _registered_date_bounds(requested_date)
    if registered_date_bounds is None:
        requested_date = ""
    requested_offer = _s(offer_status).lower()
    if requested_offer not in _PANEL_OFFER_STATES:
        requested_offer = ""
    requested_exit_country = _normalize_exit_country_filter(exit_country)
    registered_before = time.time() - REGISTERED_AGE_SECONDS
    current_page = max(1, int(page))
    per_page = max(1, int(page_size))

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        base_rows = _filter_public_rows(
            (
                row for row in load_account_public_views(None, path)
                if _s(row.get("recovery_disposition")).lower() != "recycled"
            ),
            q=q, group=group, exclude_plus=exclude_plus,
        )
        health_counts = {"all": len(base_rows), **dict.fromkeys(_PANEL_HEALTH_STATES, 0)}
        registration_counts = {"complete": 0, "pending": 0, "recycled": 0}
        age_counts = {REGISTERED_OLDER_THAN_THREE_DAYS: 0}
        offer_counts = {
            "all": len(base_rows),
            "eligible": 0, "discount": 0, "ineligible": 0, "pending": 0,
        }
        exit_country_counts: dict[str, int] = {"all": len(base_rows)}
        for row in base_rows:
            health_counts[_panel_health(row.get("health_status"))] += 1
            registration_counts[_registration_bucket(row)] += 1
            offer_counts[_panel_offer(row)] += 1
            code = _panel_exit_country(row)
            exit_country_counts[code] = exit_country_counts.get(code, 0) + 1
            registered_epoch = _epoch(row.get("registered_at"))
            if 0 < registered_epoch < registered_before:
                age_counts[REGISTERED_OLDER_THAN_THREE_DAYS] += 1
        selected = [
            row for row in base_rows
            if (not requested_registration or _registration_bucket(row) == requested_registration)
            and (not requested_health or _panel_health(row.get("health_status")) == requested_health)
            and (
                not requested_age
                or 0 < _epoch(row.get("registered_at")) < registered_before
            )
            and (
                not requested_date
                or registered_date_bounds[0]
                <= _epoch(row.get("registered_at"))
                < registered_date_bounds[1]
            )
            and (not requested_offer or _panel_offer(row) == requested_offer)
            and (not requested_exit_country or _panel_exit_country(row) == requested_exit_country)
        ]
        selected.sort(key=lambda row: _s(row.get("registered_at")), reverse=True)
        start = (current_page - 1) * per_page
        registration_counts.update(
            automatic_pending=registration_counts["pending"], manual_blocked=0,
        )
        return {
            "items": selected[start:start + per_page],
            "total": len(selected),
            "health_counts": health_counts,
            "registration_counts": registration_counts,
            "age_counts": age_counts,
            "offer_counts": offer_counts,
            "exit_country_counts": exit_country_counts,
        }

    _, connection = sqlite_store
    try:
        # Recycled mailboxes own these records until explicitly restored.  They
        # stay in SQLite for recovery, but are not part of the account library
        # or any action launched from its current filter.
        clauses: list[str] = ["recovery_disposition <> 'recycled'"]
        if exclude_plus:
            clauses.append("is_plus = 0")
        params: list[Any] = []
        selected_group = _s(group)
        if selected_group == "ungrouped":
            clauses.append("group_id = ''")
        elif selected_group:
            clauses.append("group_id = ?")
            params.append(selected_group)
        search_clause, search_params = _sqlite_keyword_predicate(q)
        if search_clause:
            clauses.append(search_clause)
            params.extend(search_params)
        base_where = " AND ".join(clauses) or "1"
        health_expr = (
            "CASE WHEN health_status IN ("
            + ",".join("?" for _ in _PANEL_HEALTH_STATES)
            + ") THEN health_status ELSE 'unknown' END"
        )
        health_counts = {"all": 0, **dict.fromkeys(_PANEL_HEALTH_STATES, 0)}
        registration_expr = (
            "CASE WHEN registration_state = 'complete' THEN 'complete' "
            "WHEN recovery_disposition = 'recycled' THEN 'recycled' ELSE 'pending' END"
        )
        registration_counts = {"complete": 0, "pending": 0, "recycled": 0}
        age_counts = {REGISTERED_OLDER_THAN_THREE_DAYS: 0}
        offer_counts = {
            "all": 0,
            "eligible": 0, "discount": 0, "ineligible": 0, "pending": 0,
        }
        exit_country_counts: dict[str, int] = {"all": 0}
        facet_hint = " INDEXED BY idx_accounts_free_facets" if (
            exclude_plus and not search_clause and not selected_group
        ) else ""
        # Compute every dropdown facet in one bounded scan.  The account table
        # is hot during registration, so four independent GROUP BY queries
        # would make merely opening the library unnecessarily expensive.
        for health, bucket, aged, offer, count in connection.execute(
            f"SELECT {health_expr}, {registration_expr}, "
            "CASE WHEN registered_epoch > 0 AND registered_epoch < ? THEN 1 ELSE 0 END, "
            f"offer_bucket, COUNT(*) FROM accounts{facet_hint} WHERE {base_where} "
            "GROUP BY 1,2,3,4",
            [*_PANEL_HEALTH_STATES, registered_before, *params],
        ):
            amount = int(count)
            health_counts[_panel_health(health)] += amount
            health_counts["all"] += amount
            if bucket in registration_counts:
                registration_counts[str(bucket)] += amount
            if int(aged or 0):
                age_counts[REGISTERED_OLDER_THAN_THREE_DAYS] += amount
            normalized = str(offer or "pending")
            if normalized not in offer_counts:
                normalized = "pending"
            offer_counts[normalized] += amount
            offer_counts["all"] += amount
        # Only two groups remain. A single indexed IN count avoids unpacking
        # every public JSON row merely to populate the dropdown totals.
        india_count = int(connection.execute(
            f"SELECT COUNT(*) FROM accounts WHERE {base_where} "
            f"AND {_PANEL_EXIT_COUNTRY_SQL} = 'IN'",
            params,
        ).fetchone()[0])
        exit_country_counts = {
            "all": health_counts["all"],
            "IN": india_count,
            "PH": health_counts["all"] - india_count,
        }
        registration_counts.update(
            automatic_pending=registration_counts["pending"], manual_blocked=0,
        )

        final_clauses = list(clauses)
        final_params = list(params)
        if requested_registration:
            final_clauses.append(f"{registration_expr} = ?")
            final_params.append(requested_registration)
        if requested_health:
            final_clauses.append(
                "CASE WHEN health_status IN ("
                + ",".join("?" for _ in _PANEL_HEALTH_STATES)
                + ") THEN health_status ELSE 'unknown' END = ?"
            )
            final_params.extend((*_PANEL_HEALTH_STATES, requested_health))
        if requested_age:
            final_clauses.append("registered_epoch > 0 AND registered_epoch < ?")
            final_params.append(registered_before)
        if requested_date:
            final_clauses.append("registered_epoch >= ? AND registered_epoch < ?")
            final_params.extend(registered_date_bounds)
        if requested_offer:
            final_clauses.append("offer_bucket = ?")
            final_params.append(requested_offer)
        if requested_exit_country:
            final_clauses.append(f"{_PANEL_EXIT_COUNTRY_SQL} = ?")
            final_params.append(requested_exit_country)
        final_where = " AND ".join(final_clauses) or "1"
        total = int(connection.execute(
            f"SELECT COUNT(*) FROM accounts WHERE {final_where}", final_params,
        ).fetchone()[0])
        items = _load_sqlite_public_views(
            connection,
            where_sql=final_where,
            params=final_params,
            limit=per_page,
            offset=(current_page - 1) * per_page,
            prefer_free_facets=bool(
                exclude_plus and (requested_health or requested_offer)
                and not requested_exit_country
                and not search_clause
                and not selected_group
            ),
        ) if total else []
        return {
            "items": items,
            "total": total,
            "health_counts": health_counts,
            "registration_counts": registration_counts,
            "age_counts": age_counts,
            "offer_counts": offer_counts,
            "exit_country_counts": exit_country_counts,
        }
    finally:
        connection.close()


_REGISTRATION_BUCKET_SQL = (
    "CASE WHEN registration_state = 'complete' THEN 'complete' "
    "WHEN recovery_disposition = 'recycled' THEN 'recycled' ELSE 'pending' END"
)
_PANEL_HEALTH_SQL = (
    "CASE WHEN health_status IN ("
    "'alive','limited','invalid','reauth_required',"
    "'registration_incomplete','error','unknown'"
    ") THEN health_status ELSE 'unknown' END"
)
_ACCOUNT_EXPORT_FORMATS = frozenset({"at", "security", "csv", "jsonl"})
_ACCOUNT_EXPORT_CSV_FIELDS = (
    "email", "password", "totp_secret", "access_token", "session_token",
    "account_id", "plan_type", "registration_state", "health_status",
    "group_id", "registered_at",
)


def _normalize_registration_filter(value: Any) -> str:
    selected = _s(value).lower()
    if selected == "automatic_pending":
        selected = "pending"
    return selected if selected in {"complete", "pending", "recycled"} else ""


def _normalize_health_filter(value: Any) -> str:
    selected = _s(value).lower()
    return selected if selected in _PANEL_HEALTH_STATES else ""


def _sqlite_account_filter(
    *,
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
) -> tuple[str, list[Any]]:
    """Build the same bounded filter used by the account panel and exports."""
    clauses: list[str] = ["recovery_disposition <> 'recycled'"]
    if exclude_plus:
        clauses.append("is_plus = 0")
    params: list[Any] = []
    search_clause, search_params = _sqlite_keyword_predicate(q)
    if search_clause:
        clauses.append(search_clause)
        params.extend(search_params)
    selected_group = _s(group)
    if selected_group == "ungrouped":
        clauses.append("group_id = ''")
    elif selected_group:
        clauses.append("group_id = ?")
        params.append(selected_group)
    registration = _normalize_registration_filter(registration_status)
    if registration:
        clauses.append(f"{_REGISTRATION_BUCKET_SQL} = ?")
        params.append(registration)
    health = _normalize_health_filter(status)
    if health:
        clauses.append(f"{_PANEL_HEALTH_SQL} = ?")
        params.append(health)
    if _s(registered_age).lower() == REGISTERED_OLDER_THAN_THREE_DAYS:
        clauses.append("registered_epoch > 0 AND registered_epoch < ?")
        params.append(time.time() - REGISTERED_AGE_SECONDS)
    registered_bounds = _registered_date_bounds(registered_date)
    if registered_bounds is not None:
        clauses.append("registered_epoch >= ? AND registered_epoch < ?")
        params.extend(registered_bounds)
    offer = _s(offer_status).lower()
    if offer in _PANEL_OFFER_STATES:
        clauses.append("offer_bucket = ?")
        params.append(offer)
    selected_exit = _normalize_exit_country_filter(exit_country)
    if selected_exit:
        clauses.append(f"{_PANEL_EXIT_COUNTRY_SQL} = ?")
        params.append(selected_exit)
    return " AND ".join(clauses) or "1", params


def query_account_registered_dates(
    *,
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
    path: Path = ACCOUNTS_FILE,
) -> list[dict[str, Any]]:
    """Count visible accounts by Shanghai calendar day without reading private rows.

    The selected date is deliberately omitted so the picker can show every
    available day under the other active filters.
    """
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        counts: dict[str, int] = {}
        for row in load_account_public_views(None, path):
            if not _record_matches_account_filter(
                row, q=q, status=status,
                registration_status=registration_status,
                registered_age=registered_age, offer_status=offer_status,
                exit_country=exit_country, group=group,
                exclude_plus=exclude_plus,
            ):
                continue
            epoch = _epoch(row.get("registered_at"))
            if epoch <= 0:
                continue
            day = datetime.fromtimestamp(epoch, SHANGHAI_TIMEZONE).date().isoformat()
            counts[day] = counts.get(day, 0) + 1
        return [
            {"date": day, "count": counts[day]}
            for day in sorted(counts, reverse=True)
        ]

    _, connection = sqlite_store
    try:
        where_sql, params = _sqlite_account_filter(
            q=q, status=status,
            registration_status=registration_status,
            registered_age=registered_age, offer_status=offer_status,
            exit_country=exit_country, group=group,
            exclude_plus=exclude_plus,
        )
        # FLOOR is supported by both SQLite and PostgreSQL. The +8 hours
        # matches _registered_date_bounds, including records near UTC midnight.
        day_expr = "FLOOR((registered_epoch + 28800) / 86400)"
        rows = connection.execute(
            f"SELECT {day_expr}, COUNT(*) FROM accounts "
            f"WHERE {where_sql} AND registered_epoch > 0 "
            "GROUP BY 1 ORDER BY 1 DESC",
            params,
        )
        dates = []
        for day_number, count in rows:
            day = datetime.fromtimestamp(int(day_number) * 86400, timezone.utc).date()
            dates.append({"date": day.isoformat(), "count": int(count)})
        return dates
    finally:
        connection.close()


def _record_matches_account_filter(
    record: dict[str, Any],
    *,
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
) -> bool:
    public = account_public_view(record)
    if _s(public.get("recovery_disposition")).lower() == "recycled":
        return False
    if exclude_plus and _is_plus_plan(public.get("plan_type")):
        return False
    search_kind, search_value = _account_search_spec(q)
    if search_kind == "emails" and _norm_email(public.get("email")) not in search_value:
        return False
    keyword = str(search_value) if search_kind == "substring" else ""
    if keyword and keyword not in _s(public.get("email")).lower() and keyword not in _s(public.get("account_id")).lower():
        return False
    group_id = _s(public.get("group_id"))
    if group == "ungrouped" and group_id:
        return False
    if group and group != "ungrouped" and group_id != group:
        return False
    registration = _normalize_registration_filter(registration_status)
    if registration and _registration_bucket(public) != registration:
        return False
    health = _normalize_health_filter(status)
    if health and _panel_health(public.get("health_status")) != health:
        return False
    if _s(registered_age).lower() == REGISTERED_OLDER_THAN_THREE_DAYS:
        registered_epoch = _epoch(public.get("registered_at"))
        if not (0 < registered_epoch < time.time() - REGISTERED_AGE_SECONDS):
            return False
    registered_bounds = _registered_date_bounds(registered_date)
    if registered_bounds is not None:
        registered_epoch = _epoch(public.get("registered_at"))
        if not (registered_bounds[0] <= registered_epoch < registered_bounds[1]):
            return False
    offer = _s(offer_status).lower()
    if offer in _PANEL_OFFER_STATES and _panel_offer(public) != offer:
        return False
    selected_exit = _normalize_exit_country_filter(exit_country)
    if selected_exit and _panel_exit_country(public) != selected_exit:
        return False
    return True


def count_account_export_rows(
    *,
    export_format: str = "security",
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
    path: Path = ACCOUNTS_FILE,
) -> int:
    """Count exportable rows using materialized flags, never private payloads."""
    kind = _s(export_format).lower()
    if kind not in _ACCOUNT_EXPORT_FORMATS:
        raise ValueError("unsupported account export format")
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        rows = [
            row for row in load_accounts(path)
            if _record_matches_account_filter(
                row, q=q, status=status,
                registration_status=registration_status,
                registered_age=registered_age, registered_date=registered_date,
                offer_status=offer_status,
                exit_country=exit_country,
                group=group,
                exclude_plus=exclude_plus,
            )
        ]
        if kind == "at":
            rows = [row for row in rows if _s(row.get("access_token"))]
        elif kind == "security":
            rows = [
                row for row in rows
                if _norm_email(row.get("email"))
                and _s(row.get("password")) and _s(row.get("totp_secret"))
            ]
        return len(rows)
    _, connection = sqlite_store
    try:
        where_sql, params = _sqlite_account_filter(
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status,
            exit_country=exit_country,
            group=group,
            exclude_plus=exclude_plus,
        )
        if kind == "at":
            where_sql += " AND has_access_token = 1"
        elif kind == "security":
            where_sql += " AND email <> '' AND has_password = 1 AND has_totp = 1"
        return int(connection.execute(
            f"SELECT COUNT(*) FROM accounts WHERE {where_sql}", params,
        ).fetchone()[0])
    finally:
        connection.close()


def _iter_account_export_rows(
    connection: Any, fields: str, where_sql: str, params: Iterable[Any],
) -> Iterable[tuple[Any, ...]]:
    """Bound PostgreSQL result memory while preserving indexed export order."""
    values = tuple(params)
    if not getattr(connection, "is_postgres", False):
        yield from connection.execute(
            f"SELECT {fields} FROM accounts WHERE {where_sql} ORDER BY canonical_key",
            values,
        )
        return
    last_key = ""
    while True:
        batch = connection.execute(
            f"SELECT canonical_key, {fields} FROM accounts "
            f"WHERE ({where_sql}) AND canonical_key > ? "
            "ORDER BY canonical_key LIMIT 200",
            [*values, last_key],
        ).fetchall()
        if not batch:
            return
        last_key = str(batch[-1][0])
        for row in batch:
            yield row[1:]


def iter_account_export_lines(
    *,
    export_format: str = "security",
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
    path: Path = ACCOUNTS_FILE,
) -> Iterable[str]:
    """Stream filtered account exports with constant application memory.

    ``at`` emits one access token per line. ``security`` is the portable
    ``email----password----TOTP`` format.
    ``csv`` contains the commonly used credential/session fields. ``jsonl``
    emits one complete stored record per line for backup and migration.
    """
    kind = _s(export_format).lower()
    if kind not in _ACCOUNT_EXPORT_FORMATS:
        raise ValueError("unsupported account export format")

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        records = (
            row for row in load_accounts(path)
            if _record_matches_account_filter(
                row, q=q, status=status,
                registration_status=registration_status,
                registered_age=registered_age, registered_date=registered_date,
                offer_status=offer_status,
                exit_country=exit_country,
                group=group,
                exclude_plus=exclude_plus,
            )
        )
        if kind == "csv":
            buffer = io.StringIO(newline="")
            writer = csv.writer(buffer, lineterminator="\n")
            writer.writerow(_ACCOUNT_EXPORT_CSV_FIELDS)
            yield buffer.getvalue()
            for record in records:
                buffer.seek(0)
                buffer.truncate(0)
                writer.writerow([record.get(field) or "" for field in _ACCOUNT_EXPORT_CSV_FIELDS])
                yield buffer.getvalue()
            return
        for record in records:
            if kind == "at":
                access_token = _s(record.get("access_token")).replace("\r", "").replace("\n", "")
                if access_token:
                    yield access_token + "\n"
            elif kind == "security":
                values = tuple(_s(record.get(field)) for field in ("email", "password", "totp_secret"))
                if not all(values):
                    continue
                yield "----".join(value.replace("\r", "").replace("\n", "") for value in values) + "\n"
            else:
                yield json.dumps(record, ensure_ascii=False, separators=(",", ":")) + "\n"
        return

    _, connection = sqlite_store
    try:
        connection.execute("PRAGMA query_only=ON")
        where_sql, params = _sqlite_account_filter(
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status,
            exit_country=exit_country,
            group=group,
            exclude_plus=exclude_plus,
        )
        if kind == "at":
            rows = _iter_account_export_rows(
                connection, "json_extract(payload, '$.access_token')",
                f"{where_sql} AND has_access_token = 1",
                params,
            )
            for (access_token,) in rows:
                value = _s(access_token).replace("\r", "").replace("\n", "")
                if value:
                    yield value + "\n"
            return
        if kind == "security":
            rows = _iter_account_export_rows(
                connection,
                "email, json_extract(payload, '$.password'), "
                "json_extract(payload, '$.totp_secret')",
                f"{where_sql} AND email <> '' AND has_password = 1 AND has_totp = 1",
                params,
            )
            for email, password, totp_secret in rows:
                values = (_s(email), _s(password), _s(totp_secret))
                if all(values):
                    yield "----".join(value.replace("\r", "").replace("\n", "") for value in values) + "\n"
            return
        if kind == "jsonl":
            rows = _iter_account_export_rows(connection, "payload", where_sql, params)
            for (payload,) in rows:
                if payload:
                    yield str(payload).replace("\r", "").replace("\n", "") + "\n"
            return

        select_fields = (
            "email",
            "json_extract(payload, '$.password')",
            "json_extract(payload, '$.totp_secret')",
            "json_extract(payload, '$.access_token')",
            "json_extract(payload, '$.session_token')",
            "account_id",
            "json_extract(payload, '$.plan_type')",
            "registration_state",
            "health_status",
            "group_id",
            "json_extract(payload, '$.registered_at')",
        )
        rows = _iter_account_export_rows(
            connection, ", ".join(select_fields), where_sql, params,
        )
        buffer = io.StringIO(newline="")
        writer = csv.writer(buffer, lineterminator="\n")
        writer.writerow(_ACCOUNT_EXPORT_CSV_FIELDS)
        yield buffer.getvalue()
        for row in rows:
            buffer.seek(0)
            buffer.truncate(0)
            writer.writerow([value if value is not None else "" for value in row])
            yield buffer.getvalue()
    finally:
        connection.close()


def load_recovery_accounts(path: Path = ACCOUNTS_FILE) -> list[dict[str, Any]]:
    """Load only unfinished scheduler rows, never the complete private account set."""
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return [
            row for row in load_accounts(path)
            if _s(row.get("registration_state") or "complete").lower() != "complete"
            and _s(row.get("recovery_disposition")).lower() != "recycled"
        ]
    _, connection = sqlite_store
    try:
        rows = connection.execute(
            "SELECT payload FROM accounts INDEXED BY idx_accounts_recovery_pending_due "
            "WHERE registration_state IN ('registration_incomplete', 'security_pending') "
            "AND recovery_disposition IN ('', 'recycle_pending') "
            "ORDER BY recovery_next_attempt_at, registered_epoch DESC, email"
        )
        return [
            record for row in rows
            if (record := _decode_payload(row[0])) is not None
        ]
    finally:
        connection.close()


def load_recovery_candidates(path: Path = ACCOUNTS_FILE) -> list[dict[str, Any]]:
    """Load the lightweight scheduler view for unfinished accounts.

    Full recovery rows can contain large cookie and session payloads.  Keeping
    every unfinished private row in the 100-slot scheduler cache wastes enough
    memory to suppress useful concurrency.  The worker still reloads the one
    authoritative full row it claims before any remote recovery or write.
    """
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return load_recovery_accounts(path)
    _, connection = sqlite_store
    try:
        rows = connection.execute(
            "SELECT public_payload, recovery_next_attempt_at, "
            "json_extract(payload, '$.security_completion_error'), "
            "json_extract(payload, '$.last_reauth_error'), "
            "json_extract(payload, '$.registration_recovery_kind'), "
            "json_extract(payload, '$.registration_identity_required'), "
            "json_extract(payload, '$.identity_recovery_attempts'), "
            "json_extract(payload, '$.secondary_recovery_attempts'), "
            "json_extract(payload, '$.security_password_change_phase'), "
            "json_extract(payload, '$.security_password_change_pending'), "
            "json_extract(payload, '$.password_reset_required'), "
            "json_extract(payload, '$.password_set'), "
            "json_extract(payload, '$.mfa_enabled'), "
            "json_extract(payload, '$.mfa_enrollment_pending'), "
            "json_extract(payload, '$.provider_ref'), "
            "json_extract(payload, '$.recovered_from_history'), "
            "CASE WHEN json_type(payload, '$.cookies') IS NOT NULL THEN 1 ELSE 0 END "
            "FROM accounts INDEXED BY idx_accounts_recovery_pending_due "
            "WHERE registration_state IN ('registration_incomplete', 'security_pending') "
            "AND recovery_disposition IN ('', 'recycle_pending') "
            "ORDER BY recovery_next_attempt_at, registered_epoch DESC, email"
        )
        candidates: list[dict[str, Any]] = []
        private_fields = (
            "security_completion_error", "last_reauth_error",
            "registration_recovery_kind", "registration_identity_required",
            "identity_recovery_attempts", "secondary_recovery_attempts",
            "security_password_change_phase", "security_password_change_pending",
            "password_reset_required", "password_set", "mfa_enabled",
            "mfa_enrollment_pending", "provider_ref", "recovered_from_history",
            "has_cookies",
        )
        for row in rows:
            try:
                public = json.loads(str(row[0]))
            except (TypeError, ValueError):
                continue
            if not isinstance(public, dict):
                continue
            public["recovery_next_attempt_at"] = float(row[1] or 0)
            for field, value in zip(private_fields, row[2:]):
                if value is not None:
                    public[field] = value
            candidates.append(public)
        return candidates
    finally:
        connection.close()


def load_account_health_candidates(
    *,
    q: str = "",
    status: str = "",
    registration_status: str = "",
    registered_age: str = "",
    registered_date: str = "",
    offer_status: str = "",
    exit_country: str = "",
    group: str = "",
    exclude_plus: bool = False,
    path: Path = ACCOUNTS_FILE,
    limit: int = 100_000,
) -> list[dict[str, str]]:
    """Return only stable identities needed to start a filtered health job."""
    max_rows = max(1, min(100_000, int(limit or 100_000)))
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        result: list[dict[str, str]] = []
        for record in load_accounts(path):
            if not _record_matches_account_filter(
                record, q=q, status=status,
                registration_status=registration_status,
                registered_age=registered_age, registered_date=registered_date,
                offer_status=offer_status,
                exit_country=exit_country,
                group=group,
                exclude_plus=exclude_plus,
            ):
                continue
            result.append({
                "key": account_delete_key(record),
                "email": _norm_email(record.get("email")),
            })
            if len(result) >= max_rows:
                break
        return result
    _, connection = sqlite_store
    try:
        connection.execute("PRAGMA query_only=ON")
        where_sql, params = _sqlite_account_filter(
            q=q, status=status, registration_status=registration_status,
            registered_age=registered_age, registered_date=registered_date,
            offer_status=offer_status,
            exit_country=exit_country,
            group=group,
            exclude_plus=exclude_plus,
        )
        rows = connection.execute(
            f"SELECT canonical_key, email FROM accounts WHERE {where_sql} "
            "ORDER BY canonical_key LIMIT ?",
            [*params, max_rows],
        )
        return [
            {"key": str(key), "email": _norm_email(email)}
            for key, email in rows
        ]
    finally:
        connection.close()


def find_account_record(email: str, path: Path = ACCOUNTS_FILE) -> dict[str, Any]:
    """Find one account by its indexed normalized email."""
    address = _norm_email(email)
    if not address:
        return {}
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return next(
            (row for row in load_accounts(path) if _norm_email(row.get("email")) == address),
            {},
        )
    _, connection = sqlite_store
    try:
        row = connection.execute(
            "SELECT payload FROM accounts WHERE email = ? LIMIT 1", (address,),
        ).fetchone()
        return _decode_payload(row[0]) if row and row[0] else {}
    finally:
        connection.close()


def load_account_public_views_for_emails(
    emails: Iterable[str],
    path: Path = ACCOUNTS_FILE,
) -> list[dict[str, Any]]:
    """Load panel-safe rows for an exact, bounded set of normalized emails."""
    wanted = sorted({_norm_email(value) for value in emails if _norm_email(value)})
    if not wanted:
        return []
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        selected = set(wanted)
        return [
            row for row in load_account_public_views(None, path)
            if _norm_email(row.get("email")) in selected
        ]
    _, connection = sqlite_store
    try:
        result: list[dict[str, Any]] = []
        for index in range(0, len(wanted), 400):
            batch = wanted[index:index + 400]
            placeholders = ",".join("?" for _ in batch)
            result.extend(_load_sqlite_public_views(
                connection,
                where_sql=f"email IN ({placeholders})",
                params=batch,
            ))
        result.sort(key=lambda row: _s(row.get("registered_at")), reverse=True)
        return result
    finally:
        connection.close()


def load_mailbox_account_public_views(
    primary_emails: Iterable[str],
    path: Path = ACCOUNTS_FILE,
) -> list[dict[str, Any]]:
    """Load accounts belonging to configured primary mailboxes and their + aliases."""
    primaries = {_norm_email(value) for value in primary_emails if _norm_email(value)}
    if not primaries:
        return []

    def base_address(value: Any) -> str:
        address = _norm_email(value)
        if not address:
            return ""
        local, domain = address.rsplit("@", 1)
        return f"{local.split('+', 1)[0]}@{domain}"

    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return [
            row for row in load_account_public_views(None, path)
            if base_address(row.get("email")) in primaries
        ]
    _, connection = sqlite_store
    try:
        result: list[dict[str, Any]] = []
        selected = sorted(primaries)
        for index in range(0, len(selected), 400):
            batch = selected[index:index + 400]
            placeholders = ",".join("?" for _ in batch)
            result.extend(_load_sqlite_public_views(
                connection,
                # The base-email index is partial.  SQLite will scan the
                # entire multi-GB table unless this predicate is explicit.
                where_sql=f"base_email <> '' AND base_email IN ({placeholders})",
                params=batch,
            ))
        result.sort(key=lambda row: _s(row.get("registered_at")), reverse=True)
        return result
    finally:
        connection.close()


def load_mailbox_account_recovery_views(
    primary_emails: Iterable[str],
    path: Path = ACCOUNTS_FILE,
) -> list[dict[str, Any]]:
    """Load only the fields needed by mailbox inventory/retry scheduling.

    The regular panel public view intentionally contains many display fields.
    Expanding that JSON for every account under every iCloud primary is far too
    expensive for an automatic scheduler.  Complete accounts only need their
    identity and state; private recovery fields are extracted for the small
    incomplete subset via guarded ``CASE`` expressions.
    """
    primaries = sorted({_norm_email(value) for value in primary_emails if _norm_email(value)})
    if not primaries:
        return []
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return load_mailbox_account_public_views(primaries, path)

    _, connection = sqlite_store
    try:
        result: list[dict[str, Any]] = []
        for index in range(0, len(primaries), 400):
            batch = primaries[index:index + 400]
            placeholders = ",".join("?" for _ in batch)
            rows = connection.execute(
                f"""
                SELECT email,
                       registration_state,
                       recovery_disposition,
                       has_password,
                       has_totp,
                       has_access_token,
                       updated_epoch,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.security_completion_error') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.health_error') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.last_reauth_error') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.registration_recovery_kind') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.registration_profile_required') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.registration_profile') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.registration_identity_required') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.identity_recovery_attempts') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_extract(payload, '$.secondary_recovery_attempts') END,
                       CASE WHEN registration_state <> 'complete'
                            THEN length(trim(COALESCE(json_extract(payload, '$.session_token'), ''))) > 0
                            ELSE FALSE END,
                       CASE WHEN registration_state <> 'complete'
                            THEN json_type(payload, '$.cookies') IS NOT NULL
                            ELSE FALSE END,
                       CASE WHEN registration_state <> 'complete'
                            THEN CAST(COALESCE(json_extract(payload, '$.remote_account_created'), '0') AS INTEGER)
                            ELSE 0 END,
                       CASE WHEN registration_state <> 'complete'
                            THEN CAST(COALESCE(json_extract(payload, '$.recovered_from_history'), '0') AS INTEGER)
                            ELSE 0 END
                  FROM accounts
                 WHERE base_email <> '' AND base_email IN ({placeholders})
                 ORDER BY registered_epoch DESC, email DESC, canonical_key
                """,
                batch,
            )
            for row in rows:
                state = _s(row[1] or "complete").lower()
                item: dict[str, Any] = {
                    "email": _norm_email(row[0]),
                    "registration_state": state,
                    "recovery_disposition": _s(row[2]).lower(),
                    "has_password": bool(row[3]),
                    "has_totp": bool(row[4]),
                    "has_access_token": bool(row[5]),
                    "updated_at": (
                        datetime.fromtimestamp(float(row[6]), tz=timezone.utc).isoformat()
                        if row[6] else ""
                    ),
                }
                if state != "complete":
                    try:
                        profile = json.loads(row[12]) if row[12] else None
                    except (TypeError, ValueError):
                        profile = None
                    profile_record = {
                        "registration_profile_required": row[11] == 1,
                        "registration_profile": profile,
                    }
                    item.update({
                        "security_completion_error": _s(row[7]),
                        "health_error": _s(row[8]),
                        "last_reauth_error": _s(row[9]),
                        "registration_recovery_kind": _s(row[10]),
                        "registration_profile_required": registration_profile_required(profile_record),
                        "registration_profile": profile,
                        "has_registration_profile": has_registration_profile(profile_record),
                        "has_confirmed_registration_profile": (
                            has_registration_profile(profile_record)
                            and isinstance(profile, dict)
                            and profile.get("confirmed") is True
                            and profile.get("source") != "generated_test"
                        ),
                        "registration_identity_required": row[13] == 1,
                        "identity_recovery_attempts": max(0, int(row[14] or 0)),
                        "secondary_recovery_attempts": max(0, int(row[15] or 0)),
                        "has_session_token": bool(row[16]),
                        "has_cookies": bool(row[17]),
                        "remote_account_created": row[18] == 1,
                        "recovered_from_history": row[19] == 1,
                    })
                result.append(item)
        result.sort(key=lambda row: _s(row.get("updated_at")), reverse=True)
        return result
    finally:
        connection.close()


def count_accounts(path: Path = ACCOUNTS_FILE) -> int:
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return len(load_accounts(path))
    _, connection = sqlite_store
    try:
        return int(connection.execute("SELECT COUNT(*) FROM accounts").fetchone()[0])
    finally:
        connection.close()


def _summarize_registration_metric_rows(rows) -> dict[str, Any]:
    duration_sum = traffic_sum = 0
    duration_count = traffic_count = 0
    for state, value in rows:
        if str(state or "complete").strip().lower() != "complete":
            continue
        if isinstance(value, str):
            try:
                value = json.loads(value)
            except (TypeError, ValueError):
                continue
        metrics = public_registration_metrics(value)
        if not metrics:
            continue
        if metrics["elapsed_seconds"] is not None:
            duration_sum += metrics["elapsed_seconds"]
            duration_count += 1
        if not metrics["complete"]:
            continue
        if metrics["total_bytes"] is not None:
            traffic_sum += metrics["total_bytes"]
            traffic_count += 1
    return {
        "average_elapsed_seconds": round(duration_sum / duration_count, 3) if duration_count else None,
        "duration_samples": duration_count,
        "average_traffic_bytes": round(traffic_sum / traffic_count, 2) if traffic_count else None,
        "traffic_samples": traffic_count,
    }


def registration_metric_summary(path: Path = ACCOUNTS_FILE) -> dict[str, Any]:
    """Summarize completed accounts from narrow indexed columns or legacy JSON."""
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return _summarize_registration_metric_rows(
            (record.get("registration_state"), record.get("registration_metrics"))
            for record in load_accounts(path)
        )
    _, connection = sqlite_store
    try:
        columns = {
            str(row[1]) for row in connection.execute("PRAGMA table_info(accounts)")
        }
        if {
            "metric_elapsed_seconds", "metric_traffic_bytes", "metric_complete",
            "registration_state",
        }.issubset(columns):
            row = connection.execute(
                """
                SELECT AVG(metric_elapsed_seconds), COUNT(metric_elapsed_seconds),
                       AVG(CASE WHEN metric_complete = 1 THEN metric_traffic_bytes END),
                       COUNT(CASE WHEN metric_complete = 1 THEN metric_traffic_bytes END)
                  FROM accounts
                 WHERE registration_state = 'complete'
                """
            ).fetchone()
            return {
                "average_elapsed_seconds": round(float(row[0]), 3) if row[0] is not None else None,
                "duration_samples": int(row[1] or 0),
                "average_traffic_bytes": round(float(row[2]), 2) if row[2] is not None else None,
                "traffic_samples": int(row[3] or 0),
            }
        rows = connection.execute(
            "SELECT json_extract(public_payload, '$.registration_state'), "
            "json_extract(public_payload, '$.registration_metrics') FROM accounts"
        )
        return _summarize_registration_metric_rows(rows)
    finally:
        connection.close()


def account_email_set(path: Path = ACCOUNTS_FILE) -> set[str]:
    """Return registered email identities without decoding full account payloads."""
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        return {
            email
            for record in load_accounts(path)
            if (email := _norm_email(record.get("email")))
        }
    _, connection = sqlite_store
    try:
        return {
            str(row[0]).strip().lower()
            for row in connection.execute(
                "SELECT email FROM accounts WHERE email <> ''"
            )
            if str(row[0]).strip()
        }
    finally:
        connection.close()


def account_group_counts(path: Path = ACCOUNTS_FILE) -> dict[str, int]:
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        counts: dict[str, int] = {}
        for record in load_accounts(path):
            group_id = _s(record.get("group_id"))
            counts[group_id] = counts.get(group_id, 0) + 1
        return counts
    _, connection = sqlite_store
    try:
        return {
            str(group_id): int(count)
            for group_id, count in connection.execute(
                "SELECT group_id, COUNT(*) FROM accounts GROUP BY group_id"
            )
        }
    finally:
        connection.close()


def account_health_counts(path: Path = ACCOUNTS_FILE) -> dict[str, int]:
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        counts: dict[str, int] = {}
        for record in load_accounts(path):
            status = normalized_health_status(record) or "unknown"
            counts[status] = counts.get(status, 0) + 1
        return counts
    _, connection = sqlite_store
    try:
        return {
            str(status or "unknown"): int(count)
            for status, count in connection.execute(
                "SELECT health_status, COUNT(*) FROM accounts GROUP BY health_status"
            )
        }
    finally:
        connection.close()


def account_store_revision(path: Path = ACCOUNTS_FILE) -> int:
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        inode, mtime, size = _snapshot_stamp(path)
        return hash((inode, mtime, size))
    _, connection = sqlite_store
    try:
        try:
            return int(_meta_value(connection, "revision") or 0)
        except ValueError:
            return 0
    finally:
        connection.close()


def replace_account_records(
    records: Iterable[dict[str, Any]],
    path: Path = ACCOUNTS_FILE,
) -> list[dict[str, Any]]:
    """Replace the account store from a JSON-compatible backup/import."""
    prepared = [dict(item) for item in records if isinstance(item, dict)]
    sqlite_store = _ensure_sqlite(Path(path))
    if sqlite_store is None:
        normalized = normalize_accounts(prepared)
        with _file_lock(path, timeout=30.0):
            _write_unlocked(path, normalized)
        return normalized

    _, connection = sqlite_store
    try:
        connection.execute("BEGIN IMMEDIATE")
        normalized = _replace_sqlite_records(connection, prepared)
        _bump_revision(connection)
        connection.commit()
        return normalized
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def export_account_records(path: Path = ACCOUNTS_FILE) -> bytes:
    payload = json.dumps(load_accounts(path), ensure_ascii=False, indent=2) + "\n"
    return payload.encode("utf-8")
