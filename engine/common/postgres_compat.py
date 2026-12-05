"""Small PostgreSQL connection adapter for the production account store.

The account store's existing SQLite queries are deliberately kept as the
reference implementation during migration.  This adapter handles the narrow
SQL dialect differences; it never opens or mutates the SQLite database.
"""
from __future__ import annotations

import os
import re
import threading
from typing import Any, Iterable

_POOL = None
_POOL_LOCK = threading.Lock()


def _pool():
    global _POOL
    if _POOL is not None:
        return _POOL
    with _POOL_LOCK:
        if _POOL is None:
            from psycopg_pool import ConnectionPool

            dsn = os.environ.get(
                "ACCOUNT_POSTGRES_DSN",
                "dbname=my_registration_accounts user=myregistration host=/var/run/postgresql",
            )
            maximum = max(1, min(40, int(os.environ.get("ACCOUNT_POSTGRES_POOL_MAX", "24"))))
            pool = ConnectionPool(
                conninfo=dsn,
                min_size=1,
                max_size=maximum,
                timeout=30.0,
                kwargs={"autocommit": True},
                open=False,
            )
            pool.open(wait=True)
            _POOL = pool
    return _POOL


def close_pool() -> None:
    global _POOL
    with _POOL_LOCK:
        pool, _POOL = _POOL, None
    if pool is not None:
        pool.close()


def _sql(sql: str) -> str:
    """Translate SQLite placeholders and planner hints without touching literals."""
    statement = re.sub(r"\s+INDEXED\s+BY\s+[A-Za-z_][A-Za-z_0-9]*", "", sql, flags=re.I)
    statement = re.sub(
        r"COALESCE\((json_extract\([^()]*\)),\s*0\)",
        r"CAST(COALESCE(\1, '0') AS INTEGER)",
        statement,
        flags=re.I,
    )
    output: list[str] = []
    in_quote = False
    index = 0
    while index < len(statement):
        char = statement[index]
        if char == "'":
            output.append(char)
            if in_quote and index + 1 < len(statement) and statement[index + 1] == "'":
                output.append("'")
                index += 2
                continue
            in_quote = not in_quote
        elif char == "?" and not in_quote:
            output.append("%s")
        elif char == "%":
            output.append("%%")
        else:
            output.append(char)
        index += 1
    return "".join(output)


def _row(value: tuple[Any, ...] | None) -> tuple[Any, ...] | None:
    if value is None:
        return None
    # SQLite json_extract returns integer 0/1 for JSON booleans.  PostgreSQL's
    # compatibility function returns text, which we normalize at the boundary.
    return tuple(int(item) if isinstance(item, str) and item in {"0", "1"} else item for item in value)


class PgCursor:
    def __init__(self, cursor=None, *, rows: list[tuple[Any, ...]] | None = None, rowcount: int = 0):
        self._cursor = cursor
        self._rows = iter(rows) if rows is not None else None
        self.rowcount = max(0, int(cursor.rowcount)) if cursor is not None and cursor.rowcount >= 0 else rowcount

    def fetchone(self):
        if self._rows is not None:
            return next(self._rows, None)
        return _row(self._cursor.fetchone())

    def fetchall(self):
        if self._rows is not None:
            return list(self._rows)
        return [_row(row) for row in self._cursor.fetchall()]

    def __iter__(self):
        return self

    def __next__(self):
        value = self.fetchone()
        if value is None:
            raise StopIteration
        return value


class PgConnection:
    is_postgres = True

    def __init__(self):
        self._pool = _pool()
        self._connection = self._pool.getconn()
        self._transaction = False
        self.total_changes = 0
        self._closed = False

    @property
    def in_transaction(self) -> bool:
        return self._transaction

    def execute(self, sql: str, params: Iterable[Any] | None = None) -> PgCursor:
        statement = str(sql).strip()
        upper = statement.upper()
        if upper.startswith("PRAGMA QUERY_ONLY") or upper == "PRAGMA OPTIMIZE":
            return PgCursor(rows=[])
        if upper.startswith("PRAGMA TABLE_INFO(ACCOUNTS)"):
            rows = self._connection.execute(
                "SELECT ordinal_position - 1, column_name, data_type "
                "FROM information_schema.columns WHERE table_schema = current_schema() "
                "AND table_name = 'accounts' ORDER BY ordinal_position"
            ).fetchall()
            return PgCursor(rows=[tuple(row) for row in rows])
        if upper == "BEGIN IMMEDIATE" or upper == "BEGIN":
            self._connection.execute("BEGIN")
            self._transaction = True
            return PgCursor(rows=[])
        cursor = self._connection.execute(_sql(statement), tuple(params or ()))
        result = PgCursor(cursor)
        if upper.startswith(("INSERT ", "UPDATE ", "DELETE ")):
            self.total_changes += result.rowcount
        return result

    def executemany(self, sql: str, params: Iterable[Iterable[Any]]) -> PgCursor:
        cursor = self._connection.cursor()
        cursor.executemany(_sql(sql), [tuple(item) for item in params])
        result = PgCursor(cursor)
        self.total_changes += result.rowcount
        return result

    def commit(self) -> None:
        if self._transaction:
            self._connection.execute("COMMIT")
            self._transaction = False

    def rollback(self) -> None:
        if self._transaction:
            self._connection.execute("ROLLBACK")
            self._transaction = False

    def close(self) -> None:
        if self._closed:
            return
        try:
            self.rollback()
        finally:
            self._pool.putconn(self._connection)
            self._closed = True


def connect() -> PgConnection:
    return PgConnection()
