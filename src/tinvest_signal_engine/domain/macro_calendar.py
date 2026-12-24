"""Pure-stdlib macro event calendar value objects (zero hardcoded schedules in ``domain/``).

External date schedules (Bank of Russia key-rate Fridays, US BLS CPI releases, etc.)
MUST be supplied by the application/service composition layer via environment JSON,
Redis, or a future read-only calendar adapter.
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Iterable, Mapping

_ISO_DAY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _normalize_date_set(values: Iterable[object] | None) -> frozenset[str]:
    if not values:
        return frozenset()
    out: set[str] = set()
    for item in values:
        text = str(item).strip()
        if _ISO_DAY_RE.fullmatch(text):
            out.add(text)
    return frozenset(out)


@dataclass(frozen=True, slots=True)
class MacroEventCalendar:
    """Immutable schedule of macro event dates (ISO ``YYYY-MM-DD``)."""

    cbr_key_rate_dates: frozenset[str] = frozenset()
    cpi_release_dates: frozenset[str] = frozenset()
    uk_cpi_release_dates: frozenset[str] = frozenset()
    us_empire_release_dates: frozenset[str] = frozenset()
    us_nfp_release_dates: frozenset[str] = frozenset()
    boc_rate_decision_dates: frozenset[str] = frozenset()
    us_ppi_release_dates: frozenset[str] = frozenset()
    us_retail_release_dates: frozenset[str] = frozenset()
    ecb_accounts_release_dates: frozenset[str] = frozenset()

    def is_cbr_key_rate_day(self, day_msk: str) -> bool:
        """Return True when ``day_msk`` (``YYYY-MM-DD``) is a scheduled CBR rate Friday."""
        return day_msk.strip() in self.cbr_key_rate_dates

    def is_cpi_release_day(self, day_et: str) -> bool:
        """Return True when ``day_et`` (``YYYY-MM-DD``) is a scheduled US CPI release day."""
        return day_et.strip() in self.cpi_release_dates

    def is_uk_cpi_release_day(self, day_uk: str) -> bool:
        """Return True when ``day_uk`` (``YYYY-MM-DD``) is a scheduled UK ONS CPI release day."""
        return day_uk.strip() in self.uk_cpi_release_dates

    def is_us_empire_release_day(self, day_et: str) -> bool:
        """Return True when ``day_et`` (``YYYY-MM-DD``) is a NY Fed Empire State Mfg release day."""
        return day_et.strip() in self.us_empire_release_dates

    def is_us_nfp_release_day(self, day_et: str) -> bool:
        """Return True when ``day_et`` (``YYYY-MM-DD``) is a US BLS NFP release day."""
        return day_et.strip() in self.us_nfp_release_dates

    def is_boc_rate_decision_day(self, day_et: str) -> bool:
        """Return True when ``day_et`` (``YYYY-MM-DD``) is a Bank of Canada rate decision day."""
        return day_et.strip() in self.boc_rate_decision_dates

    def is_us_ppi_release_day(self, day_et: str) -> bool:
        """Return True when ``day_et`` (``YYYY-MM-DD``) is a US BLS PPI release day."""
        return day_et.strip() in self.us_ppi_release_dates

    def is_us_retail_release_day(self, day_et: str) -> bool:
        """Return True when ``day_et`` (``YYYY-MM-DD``) is a US Census Retail Sales release day."""
        return day_et.strip() in self.us_retail_release_dates

    def is_ecb_accounts_day(self, day_cet: str) -> bool:
        """Return True when ``day_cet`` (``YYYY-MM-DD``) is an ECB Monetary Policy Accounts day."""
        return day_cet.strip() in self.ecb_accounts_release_dates


def parse_macro_calendar_payload(payload: str | Mapping[str, Any] | None) -> MacroEventCalendar:
    """Parse JSON string or mapping into a validated :class:`MacroEventCalendar`."""
    if payload is None:
        return MacroEventCalendar()
    data: Mapping[str, Any]
    if isinstance(payload, str):
        stripped = payload.strip()
        if not stripped:
            return MacroEventCalendar()
        parsed = json.loads(stripped)
        if not isinstance(parsed, dict):
            return MacroEventCalendar()
        data = parsed
    elif isinstance(payload, dict):
        data = payload
    else:
        return MacroEventCalendar()
    cbr_raw = data.get("cbr_key_rate_dates")
    cpi_raw = data.get("cpi_release_dates")
    uk_cpi_raw = data.get("uk_cpi_release_dates")
    emp_raw = data.get("us_empire_release_dates")
    nfp_raw = data.get("us_nfp_release_dates")
    boc_raw = data.get("boc_rate_decision_dates")
    ppi_raw = data.get("us_ppi_release_dates")
    retail_raw = data.get("us_retail_release_dates")
    ecb_acc_raw = data.get("ecb_accounts_release_dates")
    return MacroEventCalendar(
        cbr_key_rate_dates=_normalize_date_set(cbr_raw if isinstance(cbr_raw, (list, tuple, set, frozenset)) else None),
        cpi_release_dates=_normalize_date_set(cpi_raw if isinstance(cpi_raw, (list, tuple, set, frozenset)) else None),
        uk_cpi_release_dates=_normalize_date_set(
            uk_cpi_raw if isinstance(uk_cpi_raw, (list, tuple, set, frozenset)) else None
        ),
        us_empire_release_dates=_normalize_date_set(
            emp_raw if isinstance(emp_raw, (list, tuple, set, frozenset)) else None
        ),
        us_nfp_release_dates=_normalize_date_set(
            nfp_raw if isinstance(nfp_raw, (list, tuple, set, frozenset)) else None
        ),
        boc_rate_decision_dates=_normalize_date_set(
            boc_raw if isinstance(boc_raw, (list, tuple, set, frozenset)) else None
        ),
        us_ppi_release_dates=_normalize_date_set(
            ppi_raw if isinstance(ppi_raw, (list, tuple, set, frozenset)) else None
        ),
        us_retail_release_dates=_normalize_date_set(
            retail_raw if isinstance(retail_raw, (list, tuple, set, frozenset)) else None
        ),
        ecb_accounts_release_dates=_normalize_date_set(
            ecb_acc_raw if isinstance(ecb_acc_raw, (list, tuple, set, frozenset)) else None
        ),
    )
