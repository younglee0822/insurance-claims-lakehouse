"""PII masking helpers."""

from __future__ import annotations

import hashlib
import re


def mask_ssn(value: str | None) -> str | None:
    if value is None:
        return None
    digits = re.sub(r"\D", "", str(value))
    if len(digits) < 4:
        return "***-**-****"
    return f"***-**-{digits[-4:]}"


def mask_email(value: str | None) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if "@" not in text:
        return "***"
    name, domain = text.split("@", 1)
    keep = name[:1] if name else "*"
    return f"{keep}***@{domain.lower()}"


def mask_phone(value: str | None) -> str | None:
    if value is None:
        return None
    digits = re.sub(r"\D", "", str(value))
    if len(digits) < 4:
        return "****"
    return f"***-***-{digits[-4:]}"


def hash_id(value: str | None, salt: str = "claims-lakehouse") -> str | None:
    if value is None:
        return None
    return hashlib.sha256(f"{salt}:{value}".encode("utf-8")).hexdigest()[:16]
