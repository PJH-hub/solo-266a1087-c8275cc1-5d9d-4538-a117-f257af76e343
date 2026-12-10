"""Runtime configuration, all overridable through environment variables."""

from __future__ import annotations

import os


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw.strip() == "":
        return default
    try:
        value = int(raw.strip())
    except ValueError:
        return default
    return value if value > 0 else default


def _env_ports() -> list[int]:
    raw = os.environ.get("LISTEN_PORTS") or os.environ.get("PORT") or "8080"
    ports: list[int] = []
    for part in raw.split(","):
        part = part.strip()
        if not part:
            continue
        try:
            port = int(part)
        except ValueError:
            continue
        if 1 <= port <= 65535 and port not in ports:
            ports.append(port)
    return ports or [8080]


#: Root of the persistent volume (Docker named volume mounted here).
DATA_DIR: str = os.environ.get("DATA_DIR", "/data")

#: Bind address.
HOST: str = os.environ.get("HOST", "0.0.0.0")

#: One or more comma separated listen ports (defaults to 8080).
PORTS: list[int] = _env_ports()

#: Maximum accepted size in bytes of a single BSON document (declared and
#: actual structure are both enforced).  16 MiB by default.
MAX_DOC_BYTES: int = _env_int("MAX_DOC_BYTES", 16 * 1024 * 1024)

#: Maximum nesting depth of embedded documents (top-level doc is depth 0).
MAX_DEPTH: int = _env_int("MAX_DEPTH", 64)

#: Number of committed versions between automatic background compactions.
COMPACT_EVERY: int = _env_int("COMPACT_EVERY", 24)

#: Poll interval (seconds) for the maintenance/reaper thread.
MAINT_INTERVAL_SECONDS: float = float(
    os.environ.get("MAINT_INTERVAL_SECONDS", "2") or "2"
)

#: JSON control-body limit (delete batches / envelopes).
MAX_JSON_BYTES: int = _env_int("MAX_JSON_BYTES", 4 * 1024 * 1024)

#: Ticket length cap.
MAX_TICKET_LEN: int = _env_int("MAX_TICKET_LEN", 200)

SERVICE_NAME = "bson-archive"
SERVICE_VERSION = "1.1.0"
BSON_SPEC = "BSON 1.1"
