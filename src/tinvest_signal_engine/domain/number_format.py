"""Zero-safe signed number formatting shared by domain formatters (stdlib only)."""

from __future__ import annotations


def signed_float(value: float, digits: int = 2, *, thousands: bool = False) -> str:
    """Format with an explicit sign, never producing ``-0.00`` or ``+0.00``."""
    rounded = round(float(value), digits)
    sep = "," if thousands else ""
    if rounded == 0:
        return format(0.0, f"{sep}.{digits}f")
    return format(rounded, f"+{sep}.{digits}f")
