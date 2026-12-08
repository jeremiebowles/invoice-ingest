"""Tests for the Welsh Water bill parser using a real bill fixture."""

from datetime import date
from pathlib import Path

import pytest

from app.parsers.welsh_water import parse_welsh_water

FIXTURES_DIR = Path(__file__).parent / "fixtures"


def _load_fixture(name: str) -> str:
    path = FIXTURES_DIR / name
    if not path.exists():
        pytest.skip(f"Fixture {name} not found")
    return path.read_text()


class TestWelshWaterBill7034839616:
    @pytest.fixture(autouse=True)
    def parse(self):
        self.result = parse_welsh_water(_load_fixture("Welsh Water Bill 7034839616.txt"))

    def test_reference(self):
        assert self.result.supplier_reference == "7034839616"

    def test_dates(self):
        assert self.result.invoice_date == date(2026, 11, 17)
        assert self.result.due_date == date(2026, 11, 17)

    def test_amount_excludes_brought_forward_balance(self):
        # "You owe" is £322.83 incl. £13.74 from the last bill; only this period's charges post
        assert self.result.nonvat_net == 309.09
        assert self.result.vat_net == 0.0
        assert self.result.vat_amount == 0.0
        assert self.result.total == 309.09
        assert not self.result.is_credit

    def test_ledger_and_contact(self):
        assert self.result.ledger_account == 7106
        assert self.result.contact_id == "6dabb29bb05c4af8b67ba93f4318196f"

    def test_supply_address(self):
        assert self.result.deliver_to_postcode == "CF24 3LP"

    def test_description(self):
        assert self.result.description == "Water 01/06/26 - 16/11/26"

    def test_no_warnings(self):
        assert self.result.warnings == []


def test_detection():
    pytest.importorskip("fastapi")
    from main import _text_looks_like_welsh_water

    assert _text_looks_like_welsh_water(_load_fixture("Welsh Water Bill 7034839616.txt"))
    assert not _text_looks_like_welsh_water("Yü Energy invoice")
