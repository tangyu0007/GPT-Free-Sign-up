"""Copy the production account SQLite snapshot into an isolated PostgreSQL DB.

Run as the panel service user.  This program never renames, overwrites, or
deletes the SQLite source.  The target copy is transactional, and its count
and full payload digest are checked before it can be considered a candidate
for application cutover.
"""
from __future__ import annotations

import argparse
import hashlib
import os
import sqlite3
import time
from pathlib import Path


COLUMNS = (
    "canonical_key", "email", "base_email", "account_id", "group_id",
    "health_status", "registration_state", "recovery_disposition",
    "recovery_next_attempt_at", "has_password", "has_totp",
    "has_access_token", "metric_elapsed_seconds", "metric_traffic_bytes",
    "metric_complete", "registered_epoch", "updated_epoch", "payload",
    "public_payload",
)
HASH_COLUMNS = ("canonical_key", "payload", "public_payload")


def _hash_row(digest, row) -> None:
    for value in row:
        encoded = str(value if value is not None else "").encode("utf-8")
        digest.update(len(encoded).to_bytes(8, "big"))
        digest.update(encoded)


def _source(path: Path) -> sqlite3.Connection:
    if not path.is_file():
        raise RuntimeError("source is not a SQLite database")
    with path.open("rb") as stream:
        header = stream.read(16)
    if header != b"SQLite format 3\x00":
        raise RuntimeError("source is not a SQLite database")
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=30)
    connection.execute("PRAGMA query_only=ON")
    if connection.execute("PRAGMA quick_check").fetchone()[0] != "ok":
        connection.close()
        raise RuntimeError("source quick_check failed")
    return connection


def copy_snapshot(source_path: Path, dsn: str) -> dict[str, object]:
    import psycopg

    started = time.monotonic()
    source = _source(source_path)
    source.execute("BEGIN")
    source_count = int(source.execute("SELECT COUNT(*) FROM accounts").fetchone()[0])
    source_meta = source.execute("SELECT name, value FROM account_meta").fetchall()
    digest = hashlib.sha256()
    copied = 0
    select = "SELECT " + ", ".join(COLUMNS) + " FROM accounts ORDER BY canonical_key"
    target = psycopg.connect(dsn)
    try:
        with target.transaction():
            target.execute("TRUNCATE accounts, account_meta RESTART IDENTITY")
            with target.cursor().copy(
                "COPY accounts (" + ", ".join(COLUMNS) + ") FROM STDIN"
            ) as writer:
                for row in source.execute(select):
                    writer.write_row(row)
                    _hash_row(digest, (row[0], row[-2], row[-1]))
                    copied += 1
                    if copied % 5000 == 0:
                        print("COPIED", copied, "OF", source_count, flush=True)
            with target.cursor() as cursor:
                cursor.executemany(
                    "INSERT INTO account_meta(name, value) VALUES (%s, %s)",
                    source_meta,
                )
            target.execute(
                "INSERT INTO account_meta(name, value) VALUES ('postgres_schema_version', '1')"
            )
            target_count = int(target.execute("SELECT COUNT(*) FROM accounts").fetchone()[0])
            if copied != source_count or target_count != source_count:
                raise RuntimeError("target count differs from source snapshot")
        source.rollback()
    finally:
        source.close()
        target.close()
    target = psycopg.connect(dsn)
    try:
        target.execute("ANALYZE accounts")
        target.commit()
        verified = 0
        target_digest = hashlib.sha256()
        with target.cursor(name="verify_account_payloads") as cursor:
            cursor.execute(
                "SELECT " + ", ".join(HASH_COLUMNS)
                + " FROM accounts ORDER BY canonical_key COLLATE \"C\""
            )
            for row in cursor:
                _hash_row(target_digest, row)
                verified += 1
        if verified != copied or target_digest.digest() != digest.digest():
            raise RuntimeError("target payload digest differs from source snapshot")
        return {
            "accounts": copied,
            "digest": digest.hexdigest(),
            "seconds": round(time.monotonic() - started, 1),
            "source_revision": next((value for name, value in source_meta if name == "revision"), ""),
        }
    finally:
        target.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--source", required=True, type=Path)
    parser.add_argument("--dsn", default=os.environ.get(
        "ACCOUNT_POSTGRES_DSN",
        "dbname=my_registration_accounts user=myregistration host=/var/run/postgresql",
    ))
    parser.add_argument("--replace-target", action="store_true")
    args = parser.parse_args()
    if not args.replace_target:
        parser.error("--replace-target is required; the PostgreSQL target is replaced transactionally")
    result = copy_snapshot(args.source.resolve(), args.dsn)
    print("VERIFIED", result, flush=True)


if __name__ == "__main__":
    main()
