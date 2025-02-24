"""Watermark store for incremental loads."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path


def _path() -> Path:
    return Path(os.getenv("WATERMARK_PATH", "data/reports/watermarks.json"))


def load_watermarks() -> dict:
    path = _path()
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def get_watermark(source: str, default: str = "1970-01-01T00:00:00Z") -> str:
    return load_watermarks().get(source, default)


def set_watermark(source: str, value: str | None = None) -> str:
    marks = load_watermarks()
    value = value or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    marks[source] = value
    path = _path()
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(marks, indent=2), encoding="utf-8")
    return value
