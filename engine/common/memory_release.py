# -*- coding: utf-8 -*-
"""Small, process-safe helpers for returning finished-job memory to Linux."""
from __future__ import annotations

import ctypes
import gc
import os
import threading
from typing import Any


_RELEASE_LOCK = threading.Lock()
_LIBC: Any = None


def _malloc_trim() -> bool:
    """Ask glibc to return completely free arenas to the operating system."""
    global _LIBC
    if os.name != "posix":
        return False
    try:
        if _LIBC is None:
            _LIBC = ctypes.CDLL(None)
        trim = getattr(_LIBC, "malloc_trim", None)
        if trim is None:
            return False
        trim.argtypes = [ctypes.c_size_t]
        trim.restype = ctypes.c_int
        return bool(trim(0))
    except Exception:
        return False


def release_process_memory() -> dict[str, int | bool]:
    """Collect unreachable Python objects and trim glibc without raising."""
    with _RELEASE_LOCK:
        try:
            collected = int(gc.collect())
        except Exception:
            collected = 0
        return {"collected": collected, "trimmed": _malloc_trim()}
