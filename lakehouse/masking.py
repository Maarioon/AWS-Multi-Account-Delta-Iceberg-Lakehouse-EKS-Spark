"""Column-level masking by role."""
from __future__ import annotations

PII = {"email", "ssn", "phone"}
PRIVILEGED = {"compliance-admin"}


def mask_row(row: dict, role: str) -> dict:
    if role in PRIVILEGED:
        return dict(row)
    return {k: ("***" if k in PII else v) for k, v in row.items()}
