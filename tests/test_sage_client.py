"""Tests for Sage ledger lookup and due date handling in sage_client."""

from datetime import date

import pytest

from app import sage_client
from app.models import InvoiceData


def _invoice(ledger_account=7100):
    return InvoiceData(
        supplier="APAM",
        supplier_reference="May26",
        invoice_date=date(2026, 5, 1),
        due_date=None,
        description="RENT",
        is_credit=False,
        deliver_to_postcode=None,
        ledger_account=ledger_account,
        contact_id="contact-1",
        vat_net=2153.80,
        nonvat_net=0.0,
        vat_amount=430.76,
        total=2584.56,
        warnings=[],
    )


class _Resp:
    def __init__(self, status_code=200, data=None):
        self.status_code = status_code
        self._data = data or {}
        self.text = ""

    def json(self):
        return self._data

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


@pytest.fixture(autouse=True)
def _clear_cache():
    sage_client._LEDGER_ACCOUNT_IDS.clear()
    yield
    sage_client._LEDGER_ACCOUNT_IDS.clear()


# ---------------------------------------------------------------------------
# _lookup_ledger_account_id
# ---------------------------------------------------------------------------

def test_lookup_matches_nominal_code(monkeypatch):
    calls = []

    def fake_get(url, headers, params, timeout):
        calls.append(params)
        return _Resp(data={"$items": [
            {"id": "other", "nominal_code": 7127, "displayed_as": "Repairs (7127)"},
            {"id": "rent-id", "nominal_code": 7100, "displayed_as": "Rent Arcade Cardiff (7100)"},
        ]})

    monkeypatch.setattr(sage_client.requests, "get", fake_get)
    assert sage_client._lookup_ledger_account_id("tok", "biz", 7100) == "rent-id"
    assert len(calls) == 1


def test_lookup_matches_displayed_as_suffix(monkeypatch):
    monkeypatch.setattr(
        sage_client.requests,
        "get",
        lambda url, headers, params, timeout: _Resp(data={"$items": [
            {"id": "rent-id", "displayed_as": "Rent Arcade Cardiff (7100)"},
        ]}),
    )
    assert sage_client._lookup_ledger_account_id("tok", "biz", 7100) == "rent-id"


def test_lookup_falls_back_when_search_rejected(monkeypatch):
    responses = [
        _Resp(status_code=400),
        _Resp(data={"$items": [{"id": "rent-id", "nominal_code": "7100"}]}),
    ]
    monkeypatch.setattr(sage_client.requests, "get", lambda url, headers, params, timeout: responses.pop(0))
    assert sage_client._lookup_ledger_account_id("tok", "biz", 7100) == "rent-id"


def test_lookup_returns_none_when_missing(monkeypatch):
    monkeypatch.setattr(
        sage_client.requests,
        "get",
        lambda url, headers, params, timeout: _Resp(data={"$items": [{"id": "x", "nominal_code": 71000}]}),
    )
    assert sage_client._lookup_ledger_account_id("tok", "biz", 7100) is None


def test_lookup_is_cached(monkeypatch):
    calls = []

    def fake_get(url, headers, params, timeout):
        calls.append(params)
        return _Resp(data={"$items": [{"id": "rent-id", "nominal_code": 7100}]})

    monkeypatch.setattr(sage_client.requests, "get", fake_get)
    sage_client._lookup_ledger_account_id("tok", "biz", 7100)
    sage_client._lookup_ledger_account_id("tok", "biz", 7100)
    assert len(calls) == 1


# ---------------------------------------------------------------------------
# _get_ledger_account_id
# ---------------------------------------------------------------------------

def test_env_mapped_ledger_skips_lookup(monkeypatch):
    monkeypatch.setenv("SAGE_LEDGER_5001_ID", "env-5001")
    monkeypatch.setattr(sage_client, "_lookup_ledger_account_id", lambda *a: pytest.fail("lookup called"))
    assert sage_client._get_ledger_account_id(_invoice(5001), "tok", "biz") == "env-5001"


def test_unmapped_ledger_uses_lookup(monkeypatch):
    monkeypatch.setattr(sage_client, "_lookup_ledger_account_id", lambda tok, biz, code: f"id-{code}")
    assert sage_client._get_ledger_account_id(_invoice(7100), "tok", "biz") == "id-7100"


def test_unmapped_ledger_without_token_returns_none():
    assert sage_client._get_ledger_account_id(_invoice(7100)) is None


# ---------------------------------------------------------------------------
# post_purchase_invoice due date
# ---------------------------------------------------------------------------

def _capture_post(monkeypatch):
    sent = {}
    monkeypatch.setenv("SAGE_BUSINESS_ID", "biz")
    monkeypatch.setattr(sage_client, "_refresh_access_token", lambda: "tok")
    monkeypatch.setattr(sage_client, "_lookup_ledger_account_id", lambda tok, biz, code: "rent-id")
    monkeypatch.setattr(sage_client, "_already_exists", lambda *a, **k: False)

    def fake_post(url, headers, json, timeout):
        sent.update(json)
        return _Resp(data={"id": "new-id"})

    monkeypatch.setattr(sage_client.requests, "post", fake_post)
    monkeypatch.setattr(sage_client.requests, "get", lambda *a, **k: _Resp())
    return sent


def test_post_uses_explicit_due_date(monkeypatch):
    sent = _capture_post(monkeypatch)
    sage_client.post_purchase_invoice(_invoice(), date(2026, 6, 1))
    assert sent["purchase_invoice"]["due_date"] == "2026-06-01"
    assert sent["purchase_invoice"]["invoice_lines"][0]["ledger_account_id"] == "rent-id"


def test_post_defaults_due_date_to_30_days(monkeypatch):
    sent = _capture_post(monkeypatch)
    sage_client.post_purchase_invoice(_invoice())
    assert sent["purchase_invoice"]["due_date"] == "2026-05-31"


# --- /sage/read gateway path validation -------------------------------------

@pytest.mark.parametrize(
    "path,expected",
    [
        ("bank_accounts", "bank_accounts"),
        ("/ledger_entries/", "ledger_entries"),
        ("bank_accounts/abc123DEF", "bank_accounts/abc123DEF"),
    ],
)
def test_validate_read_path_accepts_allowlisted(path, expected):
    assert sage_client.validate_read_path(path) == expected


@pytest.mark.parametrize(
    "path",
    [
        "",
        "businesses",
        "bank_accounts/abc/def",
        "../token",
        "bank_accounts?x=1",
        "bank_accounts/a.b",
        "https://evil.example/bank_accounts",
    ],
)
def test_validate_read_path_rejects(path):
    with pytest.raises(ValueError):
        sage_client.validate_read_path(path)


def test_sage_read_follows_pages_and_only_gets(monkeypatch):
    calls = []

    class _R:
        def __init__(self, payload):
            self.status_code = 200
            self._payload = payload
            self.text = ""

        def json(self):
            return self._payload

    pages = [
        {"$total": 3, "$items": [{"id": 1}, {"id": 2}], "$next": "/ledger_entries?page=2"},
        {"$total": 3, "$items": [{"id": 3}], "$next": None},
    ]

    def fake_get(url, headers=None, params=None, timeout=None):
        calls.append((url, params))
        return _R(pages[len(calls) - 1])

    def forbidden(*a, **k):
        raise AssertionError("gateway must only GET")

    monkeypatch.setattr(sage_client, "_refresh_access_token", lambda: "tok")
    monkeypatch.setattr(sage_client.requests, "get", fake_get)
    monkeypatch.setattr(sage_client.requests, "post", forbidden)
    monkeypatch.setattr(sage_client.requests, "put", forbidden)
    monkeypatch.setattr(sage_client.requests, "delete", forbidden)

    out = sage_client.sage_read(
        "ledger_entries", {"from_date": "2026-01-01", "path": "x", "all_pages": "true"}, all_pages=True
    )
    assert out["count"] == 3 and out["truncated"] is False and out["total"] == 3
    assert calls[0][1] == {"from_date": "2026-01-01", "items_per_page": 200}
    assert calls[1] == ("https://api.accounting.sage.com/v3.1/ledger_entries?page=2", None)


# --- bank entries -----------------------------------------------------------

def test_bank_transfer_dry_run_posts_nothing(monkeypatch):
    def boom(*a, **k):
        raise AssertionError("no HTTP in dry run")
    monkeypatch.setattr(sage_client.requests, "post", boom)
    monkeypatch.setattr(sage_client.requests, "get", boom)
    out = sage_client.post_bank_transfer("coop", "paypal", date(2025, 4, 30), "125.00", "PayPal top-ups Apr25")
    assert out["status"] == "dry_run"
    assert out["payload"]["bank_transfer"]["amount"] == 125.0


def test_bank_transfer_rejects_bad_input():
    with pytest.raises(ValueError):
        sage_client.post_bank_transfer("a", "a", date(2025, 4, 30), 10, "x")
    with pytest.raises(ValueError):
        sage_client.post_bank_transfer("a", "b", date(2025, 4, 30), -10, "x")


def _live(monkeypatch, existing):
    posted = []
    monkeypatch.setattr(sage_client, "_refresh_access_token", lambda: "tok")
    monkeypatch.setattr(sage_client, "_get_env", lambda name: "biz")
    monkeypatch.setattr(sage_client, "_lookup_ledger_account_id", lambda t, b, code: f"led-{code}")
    monkeypatch.setattr(sage_client.requests, "get", lambda *a, **k: _Resp(200, {"$items": existing}))
    monkeypatch.setattr(sage_client.requests, "post",
                        lambda url, **k: posted.append((url, k["json"])) or _Resp(201, {"id": "new"}))
    return posted


def test_bank_entry_posts_lines_and_totals(monkeypatch):
    posted = _live(monkeypatch, [])
    out = sage_client.post_bank_entry(
        "payment", "paypal", date(2025, 4, 30), "PayPal Apr25",
        [{"nominal_code": 7606, "amount": 58.80, "tax_rate_id": "GB_STANDARD", "tax_amount": 9.80},
         {"nominal_code": 5700, "amount": "79.28"}],
        dry_run=False,
    )
    assert out["status"] == "posted"
    url, body = posted[0]
    assert url.endswith("/other_payments")
    op = body["other_payment"]
    assert op["transaction_type_id"] == "OTHER_PAYMENT"
    assert op["total_amount"] == 138.08 and op["tax_amount"] == 9.8 and op["net_amount"] == 128.28
    assert op["payment_lines"][1]["tax_rate_id"] == "GB_NO_TAX"
    assert op["payment_lines"][0]["ledger_account_id"] == "led-7606"


def test_bank_entry_skips_duplicate(monkeypatch):
    posted = _live(monkeypatch, [{"id": "old", "total_amount": "79.28", "reference": "PayPal Apr25"}])
    out = sage_client.post_bank_entry("payment", "paypal", date(2025, 4, 30), "PayPal Apr25",
                                      [{"nominal_code": 5700, "amount": 79.28}], dry_run=False)
    assert out == {"status": "skipped", "reason": "already_exists", "id": "old"}
    assert posted == []


def test_bank_entry_rejects_tax_without_rate():
    with pytest.raises(ValueError):
        sage_client.post_bank_entry("payment", "p", date(2025, 4, 30), "r",
                                    [{"nominal_code": 7606, "amount": 10, "tax_amount": 1}])


def test_supplier_payment_allocations_must_add_up(monkeypatch):
    with pytest.raises(ValueError):
        sage_client.post_supplier_payment("paypal", "ebay", date(2025, 5, 29), 26.99, "r",
                                          [{"invoice_id": "i1", "amount": 20}])
    posted = _live(monkeypatch, [])
    out = sage_client.post_supplier_payment("paypal", "ebay", date(2025, 5, 29), 26.99, "r",
                                            [{"invoice_id": "i1", "amount": 26.99}], dry_run=False)
    assert out["status"] == "posted"
    cp = posted[0][1]["contact_payment"]
    assert cp["transaction_type_id"] == "VENDOR_PAYMENT"
    assert cp["allocated_artefacts"] == [{"artefact_id": "i1", "amount": 26.99}]


def test_bank_entry_rejects_long_details():
    with pytest.raises(ValueError):
        sage_client.post_bank_entry("payment", "p", date(2025, 4, 30), "r",
                                    [{"nominal_code": 5700, "amount": 10, "details": "x" * 51}])


def test_supplier_payment_on_account(monkeypatch):
    with pytest.raises(ValueError):  # no allocations without the explicit flag
        sage_client.post_supplier_payment("coop", "yu", date(2026, 1, 26), 1977.49, "r", [])
    with pytest.raises(ValueError):  # on account can't also allocate
        sage_client.post_supplier_payment("coop", "yu", date(2026, 1, 26), 10, "r",
                                          [{"invoice_id": "i", "amount": 10}], on_account=True)
    posted = _live(monkeypatch, [])
    out = sage_client.post_supplier_payment("coop", "yu", date(2026, 1, 26), 1977.49, "r", [],
                                            dry_run=False, on_account=True)
    assert out["status"] == "posted"
    assert "allocated_artefacts" not in posted[0][1]["contact_payment"]


def test_supplier_refund_type(monkeypatch):
    out = sage_client.post_supplier_payment("coop", "yu", date(2025, 12, 31), 1652.48, "r", [],
                                            on_account=True, refund=True)
    assert out["payload"]["contact_payment"]["transaction_type_id"] == "VENDOR_REFUND"


def test_supplier_allocation_nets_to_zero(monkeypatch):
    with pytest.raises(ValueError):
        sage_client.post_supplier_allocation("edf", date(2026, 1, 7), [
            {"artefact_id": "inv", "amount": 446.54}, {"artefact_id": "poa", "amount": -400}])
    with pytest.raises(ValueError):
        sage_client.post_supplier_allocation("edf", date(2026, 1, 7), [{"artefact_id": "inv", "amount": 0}])
    posted = _live(monkeypatch, [])
    out = sage_client.post_supplier_allocation("edf", date(2026, 1, 7), [
        {"artefact_id": "inv", "amount": 446.54}, {"artefact_id": "poa", "amount": -446.54}], dry_run=False)
    assert out["status"] == "posted"
    ca = posted[0][1]["contact_allocation"]
    assert posted[0][0].endswith("/contact_allocations")
    assert ca["transaction_type_id"] == "VENDOR_ALLOCATION"
    assert [a["amount"] for a in ca["allocated_artefacts"]] == [446.54, -446.54]
