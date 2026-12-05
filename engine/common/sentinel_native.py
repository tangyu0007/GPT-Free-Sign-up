"""Optional adapters for the compiled sentinel-rs proof runtime.

The native library is deliberately feature-gated by the registration runtime.
Importing this module does not change the existing Node/V8 path, and callers
can disable the native path without changing account or mailbox storage.
"""
from __future__ import annotations

import ctypes
import json
import os
import threading
from pathlib import Path


_LIBRARY = None
_LIBRARY_LOCK = threading.Lock()
_VM_GATES: dict[int, threading.BoundedSemaphore] = {}
_VM_GATES_LOCK = threading.Lock()
DEFAULT_LIBRARY = (
    Path(__file__).resolve().parents[2] / "native" / "libsentinel_rs.so"
)


def _vm_gate(limit: int) -> threading.BoundedSemaphore:
    size = max(1, min(32, int(limit or 8)))
    with _VM_GATES_LOCK:
        gate = _VM_GATES.get(size)
        if gate is None:
            gate = _VM_GATES[size] = threading.BoundedSemaphore(size)
        return gate


def _library():
    global _LIBRARY
    if _LIBRARY is None:
        with _LIBRARY_LOCK:
            if _LIBRARY is None:
                path = Path(
                    os.environ.get("REGISTRAR_SENTINEL_LIB") or DEFAULT_LIBRARY
                )
                library = ctypes.CDLL(str(path))
                library.srs_panel_call.argtypes = [ctypes.c_char_p]
                library.srs_panel_call.restype = ctypes.c_void_p
                library.srs_free.argtypes = [ctypes.c_void_p]
                library.srs_free.restype = None
                _LIBRARY = library
    return _LIBRARY


def native_call(op: str, **payload):
    library = _library()
    wire = json.dumps(
        {"op": op, **payload},
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")
    pointer = library.srs_panel_call(wire)
    if not pointer:
        raise RuntimeError("sentinel_rs_null_response")
    try:
        response = json.loads(ctypes.string_at(pointer).decode("utf-8"))
    finally:
        library.srs_free(pointer)
    if not response.get("ok"):
        raise RuntimeError(
            "sentinel_rs: " + str(response.get("error") or "unknown error")
        )
    return response["result"]


def backend_info() -> dict:
    result = native_call("info")
    return result if isinstance(result, dict) else {}


def build_rust_sentinel(
    session,
    device_id: str,
    flow: str,
    *,
    user_agent: str = "",
    sec_ch_ua: str = "",
    diagnostic=None,
    sid: str = "",
    device_profile: dict | None = None,
) -> tuple[str, str, str]:
    from register.protocol_runtime import current_runtime_settings

    runtime = current_runtime_settings()
    profile = dict(device_profile or {})
    profile.setdefault("user_agent", user_agent)
    profile.setdefault("sec_ch_ua", sec_ch_ua)
    profile.setdefault(
        "navigator_platform", profile.get("platform") or "Win32"
    )
    profile.setdefault("navigator_vendor", "Google Inc.")
    profile.setdefault(
        "lang_full", profile.get("accept_language") or "en-US,en;q=0.9"
    )
    profile.setdefault("locale", profile["lang_full"].split(",", 1)[0])
    if "screen_width" not in profile:
        width, height = str(profile.get("screen") or "1920x1080").split("x", 1)
        profile.update(screen_width=int(width), screen_height=int(height))

    state = native_call("proof_start", fingerprint=profile, sid=sid)
    handle = state["handle"]
    try:
        headers = {
            "accept": "*/*",
            "accept-language": profile["lang_full"],
            "content-type": "text/plain;charset=UTF-8",
            "origin": "https://sentinel.openai.com",
            "referer": state["frame_referer"],
            "user-agent": profile["user_agent"],
            "sec-ch-ua": profile["sec_ch_ua"],
            "sec-ch-ua-mobile": profile.get("sec_ch_ua_mobile") or "?0",
            "sec-ch-ua-platform": profile.get("sec_ch_ua_platform")
            or '"Windows"',
            "sec-fetch-dest": "empty",
            "sec-fetch-mode": "cors",
            "sec-fetch-site": "same-origin",
        }
        response = session.post(
            state["request_url"],
            data=json.dumps(
                {"p": state["p"], "id": device_id, "flow": flow},
                separators=(",", ":"),
            ),
            headers=headers,
            timeout=runtime.timeout_for(runtime.sentinel_http_timeout),
            verify=runtime.tls_verify,
        )
        if response.status_code != 200:
            raise RuntimeError(
                f"sentinel_rs_challenge_http_{response.status_code}"
            )
        challenge = response.json()
        gate = _vm_gate(runtime.sentinel_vm_concurrency)
        if not gate.acquire(
            timeout=runtime.timeout_for(runtime.sentinel_worker_timeout)
        ):
            raise RuntimeError("sentinel_rs_vm_queue_timeout")
        try:
            if runtime.expired():
                raise RuntimeError("protocol_account_timeout")
            result = native_call(
                "proof_finish",
                handle=handle,
                challenge=challenge,
                device_id=device_id,
                flow=flow,
            )
        finally:
            gate.release()
        if callable(diagnostic):
            diagnostic(
                "Sentinel Rust VM "
                f"flow={flow} t_len={result['t_len']} "
                f"so_len={len(result['so_token'])}"
            )
            if result.get("so_warning"):
                diagnostic("Sentinel Rust SO: " + result["so_warning"])
        return result["token"], result["so_token"], result["oai_sc"]
    finally:
        native_call("proof_abort", handle=handle)
