from __future__ import annotations

import re
from typing import Optional

from app.models import InvoiceData
from app.parse_utils import parse_date, parse_money

# Welsh Water (W001) in Sage
_WELSH_WATER_CONTACT_ID = "6dabb29bb05c4af8b67ba93f4318196f"
_WELSH_WATER_LEDGER = 7106  # Water Rates; water/sewerage for shops is zero rated

# Supply address keywords -> store postcode (informational; ledger is the same for all)
_SUPPLY_POSTCODE: list[tuple[str, str]] = [
    ("albany", "CF24 3LP"),
    ("cowbridge", "CF11 9DX"),
    ("royal arcade", "CF10 1AE"),
]

_MONTHS = "January|February|March|April|May|June|July|August|September|October|November|December"


def _extract_bill_number(text: str) -> Optional[str]:
    m = re.search(r"Bill\s+No:?\s*(\d{10})", text)
    return m.group(1) if m else None


def _extract_bill_date(text: str) -> Optional[str]:
    # "Bill sent:" is followed (same or next line) by e.g. "17 November 2026".
    # English month names only, so the Welsh copy ("17 Tachwedd 2026") is ignored.
    m = re.search(r"Bill\s+sent:.*?(\d{1,2}\s+(?:" + _MONTHS + r")\s+\d{4})", text, re.DOTALL)
    return m.group(1) if m else None


def _extract_charges(text: str) -> tuple[Optional[float], bool]:
    """Charges for this bill period (excludes any balance brought forward).

    Returns (amount, is_credit).
    """
    m = re.search(r"Total\s+charges\s+this\s+bill\s+period\s+(-?)\s*£\s*(-?[\d,]+\.\d{2})\s*(CR)?", text, re.IGNORECASE)
    if not m:
        m = re.search(r"^Charges\s+(-?)\s*£\s*(-?[\d,]+\.\d{2})\s*(CR)?", text, re.IGNORECASE | re.MULTILINE)
    if not m:
        return None, False
    raw = m.group(2)
    is_credit = bool(m.group(1)) or raw.startswith("-") or bool(m.group(3))
    amount = parse_money(raw.lstrip("-"))
    return amount, is_credit


def _extract_period(text: str) -> Optional[str]:
    m = re.search(r"^Charges\s+£[\d,.]+\s*\n\s*(\d{2}/\d{2}/\d{2}\s*-\s*\d{2}/\d{2}/\d{2})", text, re.MULTILINE)
    return re.sub(r"\s+", " ", m.group(1)) if m else None


def _extract_supply_postcode(text: str) -> Optional[str]:
    # The supply address sits beside the billing address in the extracted text,
    # so look at the street line right after "SHOP & PREMISES" / "Supply address".
    m = re.search(r"Supply\s+address:(.{0,200})", text, re.IGNORECASE | re.DOTALL)
    window = (m.group(1) if m else "").lower()
    # Drop the billing address street so it doesn't win
    window = window.replace("124 cowbridge rd east", "")
    for keyword, postcode in _SUPPLY_POSTCODE:
        if keyword in window:
            return postcode
    return None


def parse_welsh_water(text: str) -> InvoiceData:
    text = text or ""
    warnings: list[str] = []

    bill_number = _extract_bill_number(text)
    if not bill_number:
        warnings.append("Bill number not found")
        bill_number = "UNKNOWN"

    bill_date = parse_date(_extract_bill_date(text))
    if not bill_date:
        warnings.append("Bill date not found")
        bill_date = parse_date("01/01/1970")

    amount, is_credit = _extract_charges(text)
    if amount is None:
        warnings.append("Charges for this bill period not found")
        amount = 0.0

    period = _extract_period(text)
    description = f"Water {period}" if period else "Water"

    postcode = _extract_supply_postcode(text)
    if not postcode:
        warnings.append("Supply address not recognised")

    return InvoiceData(
        supplier="Welsh Water",
        supplier_reference=bill_number,
        invoice_date=bill_date,
        due_date=bill_date,  # "Please arrange payment straight away"
        description=description,
        deliver_to_postcode=postcode,
        ledger_account=_WELSH_WATER_LEDGER,
        contact_id=_WELSH_WATER_CONTACT_ID,
        vat_net=0.0,
        nonvat_net=round(amount, 2),
        vat_amount=0.0,
        total=round(amount, 2),
        warnings=warnings,
        is_credit=is_credit,
    )
