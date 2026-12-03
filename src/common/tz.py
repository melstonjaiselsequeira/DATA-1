"""Timezone helper ensuring PyArrow ORC reader works cleanly on Windows."""

from __future__ import annotations

import os
from pathlib import Path


def ensure_pyarrow_tzdata() -> None:
    """Point TZDIR to the bundled tzdata zoneinfo directory on Windows if unset."""
    if os.name == "nt" and not os.environ.get("TZDIR"):
        try:
            import tzdata

            zoneinfo_dir = Path(tzdata.__file__).resolve().parent / "zoneinfo"
            if zoneinfo_dir.is_dir():
                os.environ["TZDIR"] = str(zoneinfo_dir)
        except ImportError:
            pass
