"""Credential-safe PLUS and sold account libraries.

This module intentionally contains no checkout, payment, scheduler, result,
vendor-client, or access-token dispatch code.  The only durable state is the
PLUS/sold membership index used by the two account-library pages.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import os
import re
from pathlib import Path
import sqlite3
import threading
import time
from typing import Any, Callable

from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field


PLUS_LIBRARY_SYNC_INTERVAL_SECONDS = 5 * 60


class _ClosingConnection(sqlite3.Connection):
    def __exit__(self, exc_type, exc_value, traceback):
        try:
            return super().__exit__(exc_type, exc_value, traceback)
        finally:
            self.close()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class PlusLibraryAccountRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    key: str = Field(min_length=1, max_length=512)


class PlusLibrarySmsStatusRequest(PlusLibraryAccountRequest):
    checked: bool


class PlusLibraryManager:
    """Own only the durable PLUS/sold index and its account-store projections."""

    def __init__(
        self,
        state_path: Path,
        accounts_path: Callable[[], Path],
        *,
        account_deleter: Callable[[list[str]], int] | None = None,
        account_delete_guard: Callable[[], Any] | None = None,
        legacy_state_path: Path | None = None,
    ) -> None:
        self.state_path = Path(state_path)
        self.accounts_path = accounts_path
        self.legacy_state_path = Path(legacy_state_path) if legacy_state_path else None
        self._account_deleter = account_deleter
        self._account_delete_guard = account_delete_guard
        self._lock = threading.RLock()
        self._mutation_lock = threading.Lock()
        self._sync_lock = threading.Lock()
        self._sync_at = 0.0
        self._sync_thread: threading.Thread | None = None
        self._stop = threading.Event()
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(
            str(self.state_path),
            timeout=30.0,
            check_same_thread=False,
            factory=_ClosingConnection,
        )
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA busy_timeout=30000")
        try:
            os.chmod(self.state_path, 0o600)
        except OSError:
            pass
        return connection

    def _initialize(self) -> None:
        with self._connect() as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS plus_library(
                    canonical_key TEXT PRIMARY KEY,
                    email TEXT NOT NULL DEFAULT '',
                    checkout_success INTEGER NOT NULL DEFAULT 0,
                    confirmed_plus INTEGER NOT NULL DEFAULT 0,
                    hidden INTEGER NOT NULL DEFAULT 0,
                    sms_marked INTEGER,
                    sold INTEGER NOT NULL DEFAULT 0,
                    sold_at TEXT NOT NULL DEFAULT '',
                    first_added_at TEXT NOT NULL DEFAULT '',
                    updated_at TEXT NOT NULL DEFAULT '',
                    checkout_completed_at TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS idx_account_library_email
                ON plus_library(email,first_added_at DESC);
                """
            )
            existing = int(
                connection.execute("SELECT COUNT(*) FROM plus_library").fetchone()[0]
            )
            if existing or not self.legacy_state_path or not self.legacy_state_path.is_file():
                return
            legacy_uri = self.legacy_state_path.resolve().as_uri() + "?mode=ro"
            legacy = sqlite3.connect(legacy_uri, uri=True, timeout=30.0)
            try:
                present = legacy.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='plus_library'"
                ).fetchone()
                if present is None:
                    return
                rows = legacy.execute(
                    "SELECT canonical_key,email,checkout_success,confirmed_plus,hidden,"
                    "sms_marked,sold,sold_at,first_added_at,updated_at,checkout_completed_at "
                    "FROM plus_library"
                ).fetchall()
            finally:
                legacy.close()
            connection.executemany(
                "INSERT OR IGNORE INTO plus_library("
                "canonical_key,email,checkout_success,confirmed_plus,hidden,sms_marked,"
                "sold,sold_at,first_added_at,updated_at,checkout_completed_at"
                ") VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                rows,
            )

    def request_stop(self) -> None:
        self._stop.set()

    def stop(self, timeout: float = 5.0) -> None:
        self.request_stop()
        thread = self._sync_thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=max(0.0, float(timeout)))

    def _sync_confirmed_plus_accounts(self, *, force: bool = False) -> None:
        current = time.monotonic()
        if not force and current - self._sync_at < PLUS_LIBRARY_SYNC_INTERVAL_SECONDS:
            return
        with self._sync_lock:
            current = time.monotonic()
            if not force and current - self._sync_at < PLUS_LIBRARY_SYNC_INTERVAL_SECONDS:
                return
            from common.account_store import iter_account_plus_public_rows

            now = _utc_now()
            rows: list[tuple[str, str, str]] = []
            for key, email, public in iter_account_plus_public_rows(
                Path(self.accounts_path())
            ):
                if self._stop.is_set():
                    break
                stamp = str(public.get("updated_at") or public.get("registered_at") or now)
                rows.append((str(key), str(email or "").strip().lower(), stamp))
                if len(rows) >= 500:
                    self._upsert_confirmed(rows, now)
                    rows.clear()
            if rows:
                self._upsert_confirmed(rows, now)
            self._sync_at = current

    def _upsert_confirmed(self, rows: list[tuple[str, str, str]], now: str) -> None:
        with self._connect() as connection:
            connection.executemany(
                "INSERT INTO plus_library(canonical_key,email,checkout_success,confirmed_plus,"
                "first_added_at,updated_at,checkout_completed_at) VALUES(?,?,0,1,?,?, '') "
                "ON CONFLICT(canonical_key) DO UPDATE SET email=excluded.email,confirmed_plus=1,"
                "updated_at=excluded.updated_at",
                ((key, email, stamp, now) for key, email, stamp in rows),
            )

    def _schedule_confirmed_plus_sync(self) -> None:
        current = time.monotonic()
        with self._lock:
            if self._stop.is_set() or current - self._sync_at < PLUS_LIBRARY_SYNC_INTERVAL_SECONDS:
                return
            if self._sync_thread is not None and self._sync_thread.is_alive():
                return

            def worker() -> None:
                try:
                    self._sync_confirmed_plus_accounts()
                finally:
                    with self._lock:
                        self._sync_at = max(self._sync_at, time.monotonic())
                        if self._sync_thread is threading.current_thread():
                            self._sync_thread = None

            self._sync_thread = threading.Thread(
                target=worker,
                daemon=True,
                name="plus-library-index-sync",
            )
            self._sync_thread.start()

    def plus_library(
        self,
        q: str = "",
        page: int = 1,
        page_size: int = 50,
        *,
        sold: bool = False,
    ) -> dict[str, Any]:
        self._schedule_confirmed_plus_sync()
        selected_page = max(1, int(page or 1))
        size = max(1, min(100, int(page_size or 50)))
        lines = [line.strip() for line in str(q or "").splitlines() if line.strip()]
        emails: list[str] = []
        seen: set[str] = set()
        if len(lines) > 1 or (lines and ("----" in lines[0] or re.fullmatch(r"[^@\s]+@[^@\s]+", lines[0]))):
            for line in lines:
                email = line.split("----", 1)[0].strip().lower()
                if not re.fullmatch(r"[^@\s]+@[^@\s]+", email):
                    raise ValueError("批量搜索每行必须以完整邮箱开头")
                if email not in seen:
                    seen.add(email)
                    emails.append(email)
                if len(emails) > 500:
                    raise ValueError("批量搜索一次最多 500 个邮箱")
        keyword = lines[0].lower() if len(lines) == 1 and not emails else ""
        sold_value = 1 if sold else 0
        where = "WHERE hidden=0 AND sold=?"
        args: tuple[Any, ...] = (sold_value,)
        if emails:
            where += f" AND lower(email) IN ({','.join('?' for _ in emails)})"
            args += tuple(emails)
        elif keyword:
            escaped = keyword.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            where += " AND lower(email) LIKE ? ESCAPE '\\'"
            args += (f"%{escaped}%",)
        with self._connect() as connection:
            total = int(
                connection.execute(
                    f"SELECT COUNT(*) FROM plus_library {where}", args
                ).fetchone()[0]
            )
            counts_row = connection.execute(
                "SELECT COUNT(*),SUM(checkout_success),SUM(confirmed_plus),"
                "SUM(CASE WHEN checkout_success=1 AND confirmed_plus=1 THEN 1 ELSE 0 END) "
                "FROM plus_library WHERE hidden=0 AND sold=?",
                (sold_value,),
            ).fetchone()
            rows = connection.execute(
                "SELECT canonical_key,email,checkout_success,confirmed_plus,first_added_at,"
                "updated_at,checkout_completed_at,sms_marked,sold,sold_at "
                f"FROM plus_library {where} ORDER BY first_added_at DESC,email "
                "LIMIT ? OFFSET ?",
                (*args, size, (selected_page - 1) * size),
            ).fetchall()

        keys = [str(row[0]) for row in rows]
        public_by_key: dict[str, dict[str, Any]] = {}
        if keys:
            from common.account_store import account_public_view, load_account_records_by_keys

            records = load_account_records_by_keys(keys, path=Path(self.accounts_path()))
            public_by_key = {
                key: account_public_view(record)
                for key, record in records.items()
                if isinstance(record, dict)
            }

        items: list[dict[str, Any]] = []
        for row in rows:
            public = public_by_key.get(str(row[0]), {})
            historical = bool(row[2])
            confirmed_plus = bool(row[3])
            items.append(
                {
                    "delete_key": str(row[0]),
                    "email": str(row[1] or public.get("email") or ""),
                    "checkout_success": historical,
                    "confirmed_plus": confirmed_plus,
                    "source_label": (
                        "历史收录 + 套餐检测"
                        if historical and confirmed_plus
                        else "历史收录"
                        if historical
                        else "套餐检测"
                    ),
                    "plan_type": str(
                        public.get("plan_type")
                        or ("plus" if confirmed_plus else "unknown")
                    ),
                    "plan_checked_at": str(public.get("plan_checked_at") or ""),
                    "plan_check_error": str(public.get("plan_check_error") or "")[:300],
                    "plan_check_elapsed_seconds": public.get("plan_check_elapsed_seconds"),
                    "codex_5h_remaining_percent": public.get(
                        "codex_5h_remaining_percent"
                    ),
                    "codex_5h_reset_at": str(public.get("codex_5h_reset_at") or ""),
                    "codex_7d_remaining_percent": public.get(
                        "codex_7d_remaining_percent"
                    ),
                    "codex_7d_reset_at": str(public.get("codex_7d_reset_at") or ""),
                    "codex_usage_checked_at": str(
                        public.get("codex_usage_checked_at") or ""
                    ),
                    "codex_usage_error": str(public.get("codex_usage_error") or "")[:160],
                    "health_status": str(
                        public.get("health_status") or public.get("status") or "unknown"
                    ),
                    "is_deactivated": public.get("is_deactivated") is True,
                    "has_password": bool(public.get("has_password")),
                    "has_totp": bool(public.get("has_totp")),
                    "phone_verified": public.get("phone_verified") is True
                    or str(public.get("phone_verification_status") or "").lower()
                    == "verified",
                    "sms_recorded": bool(row[7])
                    if row[7] is not None
                    else public.get("phone_verified") is True
                    or str(public.get("phone_verification_status") or "").lower()
                    == "verified",
                    "sold": bool(row[8]),
                    "sold_at": str(row[9] or ""),
                    "phone_verification_status": str(
                        public.get("phone_verification_status") or ""
                    ),
                    "registration_state": str(public.get("registration_state") or ""),
                    "registered_at": str(public.get("registered_at") or ""),
                    "added_at": str(row[4] or ""),
                    "checkout_completed_at": str(row[6] or ""),
                    "account_present": bool(public),
                }
            )
        return {
            "items": items,
            "total": total,
            "page": selected_page,
            "page_size": size,
            "counts": {
                "total": int(counts_row[0] or 0),
                "checkout_success": int(counts_row[1] or 0),
                "confirmed_plus": int(counts_row[2] or 0),
                "both": int(counts_row[3] or 0),
            },
        }

    def sold_library(self, q: str = "", page: int = 1, page_size: int = 50):
        return self.plus_library(q, page, page_size, sold=True)

    def set_plus_sms_status(self, key: str, checked: bool) -> dict[str, Any]:
        canonical_key = str(key or "").strip()
        with self._connect() as connection:
            changed = connection.execute(
                "UPDATE plus_library SET sms_marked=?,updated_at=? "
                "WHERE canonical_key=? AND hidden=0",
                (1 if checked else 0, _utc_now(), canonical_key),
            ).rowcount
        if not changed:
            raise ValueError("PLUS 库中没有这个账号")
        return {"ok": True, "sms_recorded": bool(checked)}

    def mark_plus_sold(self, key: str) -> dict[str, Any]:
        canonical_key = str(key or "").strip()
        stamp = _utc_now()
        with self._connect() as connection:
            changed = connection.execute(
                "UPDATE plus_library SET sold=1,sold_at=?,updated_at=? "
                "WHERE canonical_key=? AND hidden=0 AND sold=0",
                (stamp, stamp, canonical_key),
            ).rowcount
        if not changed:
            raise ValueError("PLUS 库中没有这个账号，或账号已经加入已售库")
        return {"ok": True, "sold": True, "sold_at": stamp}

    def library_keys(self, keys: list[str], *, sold: bool) -> list[str]:
        normalized = list(
            dict.fromkeys(
                str(key or "").strip() for key in keys if str(key or "").strip()
            )
        )
        if not normalized:
            return []
        result: set[str] = set()
        with self._connect() as connection:
            for start in range(0, len(normalized), 400):
                chunk = normalized[start : start + 400]
                marks = ",".join("?" for _ in chunk)
                rows = connection.execute(
                    "SELECT canonical_key FROM plus_library WHERE hidden=0 AND sold=? "
                    f"AND canonical_key IN ({marks})",
                    (1 if sold else 0, *chunk),
                ).fetchall()
                result.update(str(row[0]) for row in rows)
        return [key for key in normalized if key in result]

    def plus_library_candidates(self) -> list[dict[str, str]]:
        with self._connect() as connection:
            rows = connection.execute(
                "SELECT canonical_key,email FROM plus_library "
                "WHERE hidden=0 AND sold=0 ORDER BY first_added_at DESC,email,canonical_key"
            ).fetchall()
        return [
            {"key": str(row[0]), "email": str(row[1] or "").strip().lower()}
            for row in rows
            if str(row[0] or "").strip()
        ]

    def delete_plus_account(self, key: str) -> dict[str, Any]:
        canonical_key = str(key or "").strip()
        if not canonical_key or len(canonical_key) > 512:
            raise ValueError("账号标识无效")
        if not callable(self._account_deleter):
            raise RuntimeError("账号删除功能不可用")
        if callable(self._account_delete_guard):
            self._account_delete_guard()
        with self._mutation_lock, self._sync_lock:
            with self._connect() as connection:
                indexed = connection.execute(
                    "SELECT 1 FROM plus_library WHERE canonical_key=?",
                    (canonical_key,),
                ).fetchone()
            if indexed is None:
                raise ValueError("PLUS 库中没有这个账号")
            deleted = max(0, int(self._account_deleter([canonical_key]) or 0))
            now = _utc_now()
            with self._connect() as connection:
                connection.execute(
                    "UPDATE plus_library SET hidden=1,updated_at=? WHERE canonical_key=?",
                    (now, canonical_key),
                )
            self._sync_at = time.monotonic()
        return {
            "ok": True,
            "deleted": deleted,
            "removed_from_plus_library": True,
            "message": "账号已永久删除，并已从 PLUS 库移除",
        }


def build_plus_library_router(manager: PlusLibraryManager) -> APIRouter:
    router = APIRouter(prefix="/api/one-stop", tags=["account-library"])

    def call(function: Callable[..., Any], *args: Any, **kwargs: Any) -> Any:
        try:
            return function(*args, **kwargs)
        except ValueError as error:
            raise HTTPException(400, str(error)) from None
        except RuntimeError as error:
            raise HTTPException(409, str(error)) from None

    @router.get("/plus-library")
    def plus_library(
        q: str = "",
        page: int = Query(1, ge=1),
        page_size: int = Query(50, ge=1, le=100),
    ) -> JSONResponse:
        return JSONResponse(
            call(manager.plus_library, q, page, page_size),
            headers={"Cache-Control": "no-store"},
        )

    @router.post("/plus-library/delete")
    def plus_library_delete(body: PlusLibraryAccountRequest) -> JSONResponse:
        return JSONResponse(
            call(manager.delete_plus_account, body.key),
            headers={"Cache-Control": "no-store"},
        )

    @router.post("/plus-library/sms-status")
    def plus_library_sms_status(body: PlusLibrarySmsStatusRequest) -> JSONResponse:
        return JSONResponse(
            call(manager.set_plus_sms_status, body.key, body.checked),
            headers={"Cache-Control": "no-store"},
        )

    @router.post("/plus-library/sold")
    def plus_library_sold(body: PlusLibraryAccountRequest) -> JSONResponse:
        return JSONResponse(
            call(manager.mark_plus_sold, body.key),
            headers={"Cache-Control": "no-store"},
        )

    @router.get("/sold-library")
    def sold_library(
        q: str = "",
        page: int = Query(1, ge=1),
        page_size: int = Query(50, ge=1, le=100),
    ) -> JSONResponse:
        return JSONResponse(
            call(manager.sold_library, q, page, page_size),
            headers={"Cache-Control": "no-store"},
        )

    return router
