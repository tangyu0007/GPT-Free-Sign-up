"""Optional bridge to the panel's persistent network audit."""
from __future__ import annotations

from typing import Any

try:
    from network_audit import instrument_network_session
except ImportError:  # The embedded engine can still run without the panel root.
    def instrument_network_session(session: Any, *_args: Any, **_kwargs: Any) -> Any:
        return session


__all__ = ["instrument_network_session"]
