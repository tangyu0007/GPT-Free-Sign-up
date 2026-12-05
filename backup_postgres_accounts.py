"""Create and verify a private daily backup of the production account database."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import re
import subprocess


ROOT = Path(__file__).resolve().parent
BACKUP_DIR = ROOT / "data" / "postgres_backups"
DATABASE_DSN = "dbname=my_registration_accounts user=myregistration host=/var/run/postgresql"
NAME_RE = re.compile(r"accounts-(\d{8}T\d{6}Z)\.dump")


def main() -> None:
    if BACKUP_DIR.is_symlink():
        raise RuntimeError("backup directory must not be a symlink")
    BACKUP_DIR.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(BACKUP_DIR, 0o700)
    now = datetime.now(timezone.utc)
    stamp = now.strftime("%Y%m%dT%H%M%SZ")
    final = BACKUP_DIR / f"accounts-{stamp}.dump"
    temporary = BACKUP_DIR / f"accounts-{stamp}.dump.inprogress"
    if final.exists() or temporary.exists():
        raise RuntimeError("backup filename already exists")
    try:
        subprocess.run(
            ["pg_dump", "-Fc", "-Z", "6", "-f", str(temporary), DATABASE_DSN],
            check=True, timeout=900,
        )
        os.chmod(temporary, 0o600)
        if temporary.stat().st_size < 1024:
            raise RuntimeError("PostgreSQL backup is unexpectedly small")
        with open(os.devnull, "wb") as sink:
            subprocess.run(
                ["pg_restore", "-f", "-", str(temporary)],
                stdout=sink, check=True, timeout=900,
            )
        temporary.replace(final)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise

    cutoff = now - timedelta(days=3)
    for candidate in BACKUP_DIR.iterdir():
        match = NAME_RE.fullmatch(candidate.name)
        if not match or candidate.is_symlink() or not candidate.is_file():
            continue
        created = datetime.strptime(match.group(1), "%Y%m%dT%H%M%SZ").replace(tzinfo=timezone.utc)
        if created < cutoff:
            candidate.unlink()
    print(f"BACKUP_OK {final.name} {final.stat().st_size} bytes", flush=True)


if __name__ == "__main__":
    main()
