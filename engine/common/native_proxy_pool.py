"""Optional Rust parser for large proxy pools; unsupported input uses Python."""
from __future__ import annotations

import ctypes
import os
import sys
import threading
from pathlib import Path


_LOCK = threading.Lock()
_LIBRARY = None
_CHECKED_PATH = None
_ROOT = Path(__file__).resolve().parents[2]
_NAME = "registration_proxy_pool.dll" if sys.platform == "win32" else "libregistration_proxy_pool.so"
_DEFAULT = _ROOT / "native" / "proxy_pool" / "target" / "release" / _NAME


def _library():
    global _LIBRARY, _CHECKED_PATH
    if os.environ.get("REGISTRAR_PROXY_POOL_NATIVE_ENABLED", "1").strip().lower() in {"0", "false", "no"}:
        return None
    path = Path(os.environ.get("REGISTRAR_PROXY_POOL_LIB") or _DEFAULT)
    with _LOCK:
        if str(path) == _CHECKED_PATH:
            return _LIBRARY
        _CHECKED_PATH = str(path)
        _LIBRARY = None
        if not path.is_file():
            return None
        try:
            library = ctypes.CDLL(str(path))
            library.rpp_parse.argtypes = [
                ctypes.c_void_p, ctypes.c_size_t,
                ctypes.c_void_p, ctypes.c_size_t,
                ctypes.POINTER(ctypes.c_size_t),
            ]
            library.rpp_parse.restype = ctypes.c_void_p
            library.rpp_free.argtypes = [ctypes.c_void_p]
            library.rpp_free.restype = None
            _LIBRARY = library
        except (OSError, AttributeError):
            pass
        return _LIBRARY


def parse_proxy_pool(raw: bytes, country: str = "") -> list[str] | None:
    """Return None when the binary is absent or a proxy shape needs Python."""
    library = _library()
    if library is None:
        return None
    raw_buffer = ctypes.create_string_buffer(raw)
    country_buffer = ctypes.create_string_buffer(country.encode("ascii"))
    output_len = ctypes.c_size_t()
    pointer = library.rpp_parse(
        raw_buffer, len(raw), country_buffer, len(country), ctypes.byref(output_len)
    )
    if not pointer:
        return None
    try:
        result = ctypes.string_at(pointer, output_len.value).decode("utf-8")
    finally:
        library.rpp_free(pointer)
    return result.split("\n") if result else []
