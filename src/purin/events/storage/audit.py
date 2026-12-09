"""Redact credentials in text and structured values displayed in historical records."""

from typing import Any

from purin.memory.security import contains_secret, redact


def redact_audit_value(value: Any) -> Any:
    if isinstance(value, str):
        return redact(value) if contains_secret(value) else value
    if isinstance(value, dict):
        return {
            key: "[敏感信息已隐藏]" if contains_secret(f"{key}=") else redact_audit_value(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_audit_value(item) for item in value]
    return value
