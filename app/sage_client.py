from __future__ import annotations

import os
import hashlib
import logging
import base64
import re
import time
from datetime import date, timedelta
from typing import Any, Dict, Optional

import requests
from google.cloud import secretmanager

from app.models import InvoiceData

SAGE_TOKEN_URL = "https://oauth.accounting.sage.com/token"
SAGE_API_BASE = "https://api.accounting.sage.com/v3.1"
logger = logging.getLogger(__name__)

_TOKEN_LOCK_COLLECTION = "token_locks"
_TOKEN_LOCK_DOC = "sage_refresh"
_TOKEN_LOCK_TTL = 45      # seconds before a held lock is treated as stale (crashed worker)
_TOKEN_LOCK_MAX_WAIT = 30 # max seconds a worker will wait for the lock
_TOKEN_LOCK_POLL = 2      # polling interval in seconds

_ATTACHMENT_CONTEXT_TYPES = {
    "purchase_invoice": "PURCHASE_INVOICE",
    "purchase_credit_note": "PURCHASE_CREDIT_NOTE",
}
_ATTACHMENT_CONTEXT_TYPE_IDS: dict[str, str] = {}
_LEDGER_ACCOUNT_IDS: dict[int, str] = {}


def _get_env(name: str) -> Optional[str]:
    value = os.getenv(name)
    return value.strip() if value else None


def _sha256(value: Optional[str]) -> Optional[str]:
    if not value:
        return None
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def sage_env_hashes() -> Dict[str, Optional[str]]:
    return {
        "SAGE_CLIENT_ID": _sha256(_get_env("SAGE_CLIENT_ID")),
        "SAGE_CLIENT_SECRET": _sha256(_get_env("SAGE_CLIENT_SECRET")),
        "SAGE_REFRESH_TOKEN": _sha256(_get_env("SAGE_REFRESH_TOKEN")),
        "SAGE_REFRESH_SECRET_NAME": _sha256(_get_env("SAGE_REFRESH_SECRET_NAME")),
    }


def _get_refresh_token() -> Optional[str]:
    secret_name = _get_env("SAGE_REFRESH_SECRET_NAME")
    if secret_name:
        client = secretmanager.SecretManagerServiceClient()
        version = client.access_secret_version(name=f"{secret_name}/versions/latest")
        return version.payload.data.decode("utf-8").strip()
    return _get_env("SAGE_REFRESH_TOKEN")


def _store_refresh_token(refresh_token: str) -> None:
    secret_name = _get_env("SAGE_REFRESH_SECRET_NAME")
    if not secret_name:
        return
    client = secretmanager.SecretManagerServiceClient()
    new_version = client.add_secret_version(
        parent=secret_name,
        payload={"data": refresh_token.encode("utf-8")},
    )
    # Destroy all previous versions so we don't accumulate billable versions.
    # (DISABLED versions still count as "active" for Secret Manager billing —
    # only DESTROYED versions stop being charged.)
    new_version_id = new_version.name.split("/")[-1]
    try:
        for version in client.list_secret_versions(
            request={"parent": secret_name, "filter": "state:ENABLED OR state:DISABLED"}
        ):
            vid = version.name.split("/")[-1]
            if vid != new_version_id:
                client.destroy_secret_version(name=version.name)
    except Exception:
        logger.exception("Failed to destroy old secret versions; continuing")


def _acquire_token_lock() -> bool:
    """Atomically acquire the token refresh lock. Returns True if acquired.
    Fails open (returns True) if Firestore is unavailable, so a Firestore outage
    never blocks invoice processing entirely."""
    from google.cloud import firestore as _fs
    from google.api_core.exceptions import AlreadyExists
    try:
        db = _fs.Client(database=_get_env("FIRESTORE_DATABASE") or None)
        lock_ref = db.collection(_TOKEN_LOCK_COLLECTION).document(_TOKEN_LOCK_DOC)
        # Stale lock cleanup: if existing lock is older than TTL, delete it first.
        try:
            snap = lock_ref.get()
            if snap.exists:
                age = time.time() - (snap.to_dict() or {}).get("locked_at_epoch", 0)
                if age > _TOKEN_LOCK_TTL:
                    lock_ref.delete()
        except Exception:
            pass
        # Atomic create — raises AlreadyExists if another worker holds the lock.
        lock_ref.create({
            "locked_at_epoch": time.time(),
            "locked_at": _fs.SERVER_TIMESTAMP,
        })
        return True
    except AlreadyExists:
        return False
    except Exception as exc:
        logger.warning("Token lock acquire failed (proceeding without lock): %s", exc)
        return True  # fail open


def _release_token_lock() -> None:
    """Release the token refresh lock by deleting the Firestore document."""
    try:
        from google.cloud import firestore as _fs
        db = _fs.Client(database=_get_env("FIRESTORE_DATABASE") or None)
        db.collection(_TOKEN_LOCK_COLLECTION).document(_TOKEN_LOCK_DOC).delete()
    except Exception as exc:
        logger.warning("Token lock release failed: %s", exc)


def _wait_for_token_lock() -> None:
    """Poll Firestore until the token lock is released or TTL/timeout is reached."""
    try:
        from google.cloud import firestore as _fs
        db = _fs.Client(database=_get_env("FIRESTORE_DATABASE") or None)
        lock_ref = db.collection(_TOKEN_LOCK_COLLECTION).document(_TOKEN_LOCK_DOC)
        deadline = time.time() + _TOKEN_LOCK_MAX_WAIT
        while time.time() < deadline:
            time.sleep(_TOKEN_LOCK_POLL)
            try:
                snap = lock_ref.get()
                if not snap.exists:
                    return  # lock released
                age = time.time() - (snap.to_dict() or {}).get("locked_at_epoch", 0)
                if age > _TOKEN_LOCK_TTL:
                    return  # stale lock, safe to proceed
            except Exception:
                return  # Firestore error, proceed anyway
    except Exception as exc:
        logger.warning("Token lock wait failed (proceeding): %s", exc)


def _refresh_access_token() -> str:
    client_id = _get_env("SAGE_CLIENT_ID")
    client_secret = _get_env("SAGE_CLIENT_SECRET")
    if not client_id or not client_secret:
        raise RuntimeError("Missing Sage OAuth env vars")

    acquired = _acquire_token_lock()
    if not acquired:
        logger.info("Sage token refresh lock held by another worker; waiting...")
        _wait_for_token_lock()
        acquired = _acquire_token_lock()
        if not acquired:
            logger.warning("Could not acquire token refresh lock after waiting; proceeding anyway")

    try:
        # Read the refresh token INSIDE the lock so that a worker which waited
        # picks up the newly-rotated token stored by the worker that just finished.
        refresh_token = _get_refresh_token()
        if not refresh_token:
            raise RuntimeError("Missing Sage OAuth env vars")

        resp = requests.post(
            SAGE_TOKEN_URL,
            data={
                "grant_type": "refresh_token",
                "refresh_token": refresh_token,
                "client_id": client_id,
                "client_secret": client_secret,
            },
            headers={"Accept": "application/json"},
            timeout=30,
        )
        if resp.status_code >= 400:
            # The default requests exception message drops the response body, which is where
            # Sage tells us whether this is invalid_grant, invalid_client, etc.
            snippet = (resp.text or "")[:2000]
            body: Dict[str, Any]
            try:
                body = resp.json()
            except Exception:
                body = {"raw": snippet}

            # Do not log tokens even if Sage ever returned them unexpectedly.
            redacted = dict(body) if isinstance(body, dict) else {"raw": snippet}
            for k in ("access_token", "refresh_token", "id_token"):
                if k in redacted:
                    redacted[k] = "<redacted>"

            logger.error(
                "Sage token refresh failed: HTTP %s body=%s env_hashes=%s",
                resp.status_code,
                redacted,
                sage_env_hashes(),
            )
            raise RuntimeError(f"Sage token refresh failed: HTTP {resp.status_code} {redacted}")

        data = resp.json()
        new_refresh = data.get("refresh_token")
        if new_refresh:
            try:
                _store_refresh_token(new_refresh)
            except Exception:
                logger.critical(
                    "CRITICAL: Failed to store rotated refresh token in Secret Manager. "
                    "The old token is now invalid. "
                    "New token hash: %s",
                    _sha256(new_refresh),
                    exc_info=True,
                )
                raise
        return data["access_token"]
    finally:
        if acquired:
            _release_token_lock()


def check_sage_auth() -> Dict[str, Any]:
    try:
        access_token = _refresh_access_token()
    except Exception as exc:
        return {"status": "error", "message": str(exc)}
    return {"status": "ok", "access_token": access_token[:10] + "..."}


def debug_refresh() -> Dict[str, Any]:
    try:
        _refresh_access_token()
    except Exception as exc:
        return {"status": "error", "message": str(exc)}
    return {"status": "ok"}


def debug_refresh_token(refresh_token: str) -> Dict[str, Any]:
    """Test a specific refresh token value (does NOT store the rotated token)."""
    client_id = _get_env("SAGE_CLIENT_ID")
    client_secret = _get_env("SAGE_CLIENT_SECRET")

    if not client_id or not client_secret:
        return {"status": "error", "message": "Missing Sage OAuth env vars"}

    # WARNING: This burns the provided token without saving the replacement.
    # Only use for one-off diagnostics, never for the production token.
    resp = requests.post(
        SAGE_TOKEN_URL,
        data={
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        },
        headers={"Accept": "application/json"},
        timeout=30,
    )
    if resp.status_code >= 400:
        try:
            body = resp.json()
        except ValueError:
            body = {"raw": resp.text[:2000]}
        redacted = dict(body) if isinstance(body, dict) else {"raw": resp.text[:2000]}
        for k in ("access_token", "refresh_token", "id_token"):
            if k in redacted:
                redacted[k] = "<redacted>"
        logger.error(
            "Sage debug refresh token failed: HTTP %s body=%s env_hashes=%s",
            resp.status_code,
            redacted,
            sage_env_hashes(),
        )
        return {"status": "error", "http_status": resp.status_code, "body": body}
    return {"status": "ok"}

def exchange_auth_code(code: str, redirect_uri: str = "https://oauth.pstmn.io/v1/browser-callback") -> Dict[str, Any]:
    client_id = _get_env("SAGE_CLIENT_ID")
    client_secret = _get_env("SAGE_CLIENT_SECRET")

    if not client_id or not client_secret:
        raise RuntimeError("Missing Sage OAuth env vars")

    resp = requests.post(
        SAGE_TOKEN_URL,
        data={
            "grant_type": "authorization_code",
            "code": code,
            "redirect_uri": redirect_uri,
            "client_id": client_id,
            "client_secret": client_secret,
        },
        headers={"Accept": "application/json"},
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()

    new_refresh = data.get("refresh_token")
    if new_refresh:
        try:
            _store_refresh_token(new_refresh)
            logger.info("Stored refresh token from code exchange in Secret Manager")
        except Exception:
            logger.critical(
                "CRITICAL: Failed to store refresh token from code exchange. "
                "Token hash: %s -- manually store this token or re-auth.",
                _sha256(new_refresh),
                exc_info=True,
            )
            # Don't re-raise here: return the tokens so the caller can recover manually.

    return data


def _get_ledger_account_id(
    invoice: InvoiceData,
    access_token: Optional[str] = None,
    business_id: Optional[str] = None,
) -> Optional[str]:
    if invoice.ledger_account == 5001:
        return _get_env("SAGE_LEDGER_5001_ID")
    if invoice.ledger_account == 5002:
        return _get_env("SAGE_LEDGER_5002_ID")
    if invoice.ledger_account == 5004:
        return _get_env("SAGE_LEDGER_5004_ID")
    if invoice.ledger_account == 7127:
        return _get_env("SAGE_LEDGER_7127_ID")
    if invoice.ledger_account == 7801:
        return _get_env("SAGE_LEDGER_7801_ID")
    if invoice.ledger_account and access_token and business_id:
        return _lookup_ledger_account_id(access_token, business_id, int(invoice.ledger_account))
    return None


def _lookup_ledger_account_id(access_token: str, business_id: str, nominal_code: int) -> Optional[str]:
    """Find a ledger account's Sage ID by its nominal code (e.g. 7100)."""
    cached = _LEDGER_ACCOUNT_IDS.get(nominal_code)
    if cached:
        return cached
    suffix = f"({nominal_code})"
    for params in (
        {"search": str(nominal_code), "attributes": "nominal_code", "items_per_page": 200},
        {"attributes": "nominal_code", "items_per_page": 200},
    ):
        resp = requests.get(
            f"{SAGE_API_BASE}/ledger_accounts",
            headers=_sage_headers(access_token, business_id),
            params=params,
            timeout=30,
        )
        if resp.status_code >= 400:
            logger.info("Ledger account lookup %s: HTTP %s", params, resp.status_code)
            continue
        for item in resp.json().get("$items") or []:
            if not isinstance(item, dict):
                continue
            code = item.get("nominal_code")
            displayed = str(item.get("displayed_as") or "").strip()
            if str(code) == str(nominal_code) or displayed.endswith(suffix):
                ledger_id = item.get("id")
                if ledger_id:
                    _LEDGER_ACCOUNT_IDS[nominal_code] = ledger_id
                    return ledger_id
    return None


def _get_tax_rate_ids() -> tuple[str, str]:
    standard = _get_env("SAGE_TAX_STANDARD_ID") or "GB_STANDARD"
    zero = _get_env("SAGE_TAX_ZERO_ID") or "GB_ZERO"
    return standard, zero


def _compute_due_date(invoice_date: date) -> date:
    return invoice_date + timedelta(days=30)


def _build_invoice_lines(
    invoice: InvoiceData, ledger_account_id: str
) -> tuple[list[Dict[str, Any]], float, float, float]:
    tax_standard_id, tax_zero_id = _get_tax_rate_ids()

    vat_net = round(invoice.vat_net, 2)
    nonvat_net = round(invoice.nonvat_net, 2)
    vat_amount = round(invoice.vat_amount, 2)
    net_amount = round(vat_net + nonvat_net, 2)
    total_amount = round(net_amount + vat_amount, 2)

    invoice_lines: list[Dict[str, Any]] = []
    if vat_net > 0:
        invoice_lines.append(
            {
                "description": invoice.description or "Purchases",
                "ledger_account_id": ledger_account_id,
                "quantity": 1,
                "unit_price": vat_net,
                "net_amount": vat_net,
                "tax_rate_id": tax_standard_id,
                "tax_amount": vat_amount,
                "total_amount": round(vat_net + vat_amount, 2),
            }
        )

    if nonvat_net > 0:
        invoice_lines.append(
            {
                "description": invoice.description or "Purchases",
                "ledger_account_id": ledger_account_id,
                "quantity": 1,
                "unit_price": nonvat_net,
                "net_amount": nonvat_net,
                "tax_rate_id": tax_zero_id,
                "tax_amount": 0,
                "total_amount": nonvat_net,
            }
        )

    if not invoice_lines:
        raise RuntimeError("Invoice has no line amounts to post")

    return invoice_lines, net_amount, vat_amount, total_amount


def _sage_headers(access_token: str, business_id: str) -> Dict[str, str]:
    return {
        "Authorization": f"Bearer {access_token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
        "X-Session-Company-Id": business_id,
    }


def _raise_for_status_with_body(resp: requests.Response, context: str) -> None:
    try:
        resp.raise_for_status()
    except requests.HTTPError as exc:
        body_text = resp.text or ""
        snippet = body_text[:1000]
        logger.error("%s failed: HTTP %s", context, resp.status_code)
        if snippet:
            logger.error("%s response body: %s", context, snippet)
        try:
            data = resp.json()
            logger.error("%s response json: %s", context, data)
        except Exception:
            pass
        raise RuntimeError(f"{context} failed: HTTP {resp.status_code} {snippet}") from exc


def _already_exists(
    access_token: str,
    business_id: str,
    endpoint: str,
    number: str,
    number_field: str,
    contact_id: Optional[str] = None,
) -> bool:
    if not number or number == "UNKNOWN":
        return False
    target = str(number).strip().upper()

    def _norm(value: Any) -> str:
        return str(value).strip().upper()

    def _matches(item: Dict[str, Any]) -> bool:
        for key in (number_field, "reference", "vendor_reference", "displayed_as"):
            value = item.get(key)
            if value and _norm(value) == target:
                return True
        return False

    contact_filter = f" and contact_id eq '{contact_id}'" if contact_id else ""
    candidates = [
        {"search": number, "items_per_page": 50},
        {number_field: number},
        {"reference": number},
        {"vendor_reference": number},
        {"filter": f"{number_field} eq '{number}'"},
        {"filter": f"reference eq '{number}'"},
        {"filter": f"vendor_reference eq '{number}'"},
        {"filter": f"vendor_reference eq '{number}'{contact_filter}"},
        {"filter": f"reference eq '{number}'{contact_filter}"},
        {"filter": f"{number_field} eq '{number}'{contact_filter}"},
    ]
    if contact_id:
        candidates.insert(
            0, {"contact_id": contact_id, "vendor_reference": number, "items_per_page": 50}
        )
        candidates.insert(1, {"contact_id": contact_id, "reference": number, "items_per_page": 50})
    for params in candidates:
        try:
            resp = requests.get(
                f"{SAGE_API_BASE}/{endpoint}",
                headers=_sage_headers(access_token, business_id),
                params=params,
                timeout=30,
            )
            if resp.status_code >= 400:
                continue
            data = resp.json()
            items = data.get("$items") or []
            for item in items:
                if not isinstance(item, dict):
                    continue
                if _matches(item):
                    logger.info(
                        "Sage duplicate match on %s for %s",
                        endpoint,
                        number,
                        extra={"params": params, "id": item.get("id")},
                    )
                    return True
                if contact_id and item.get("contact", {}).get("id") == contact_id:
                    if _matches(item):
                        logger.info(
                            "Sage duplicate match on %s for %s (contact)",
                            endpoint,
                            number,
                            extra={"params": params, "id": item.get("id")},
                        )
                        return True
            if items:
                logger.info(
                    "Sage duplicate candidate(s) returned for %s on %s",
                    number,
                    endpoint,
                    extra={"params": params, "count": len(items)},
                )
        except Exception as exc:
            logger.info("Sage duplicate check failed for %s: %s", params, exc)
            continue

    try:
        resp = requests.get(
            f"{SAGE_API_BASE}/transactions",
            headers=_sage_headers(access_token, business_id),
            params={"search": number, "items_per_page": 50},
            timeout=30,
        )
        if resp.status_code < 400:
            data = resp.json()
            items = data.get("$items") or []
            for item in items:
                if not isinstance(item, dict):
                    continue
                if _matches(item):
                    logger.info(
                        "Sage duplicate match on transactions for %s",
                        number,
                        extra={"id": item.get("id")},
                    )
                    return True
    except Exception as exc:
        logger.info("Sage duplicate check failed for transactions: %s", exc)
    return False


def find_sage_invoice_id(reference: str, is_credit: bool = False) -> Optional[str]:
    """Return the Sage ID of an existing purchase invoice/credit note, or None if not found.

    Uses the same multi-strategy candidate loop as _already_exists so it succeeds
    as long as at least one Sage query format returns the invoice.
    """
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id or not reference or reference == "UNKNOWN":
        return None
    access_token = _refresh_access_token()
    endpoint = "purchase_credit_notes" if is_credit else "purchase_invoices"
    number_field = "credit_note_number" if is_credit else "invoice_number"
    target = str(reference).strip().upper()

    def _norm(value: Any) -> str:
        return str(value).strip().upper()

    def _matches(item: Dict[str, Any]) -> bool:
        for key in (number_field, "reference", "vendor_reference", "displayed_as"):
            value = item.get(key)
            if value and _norm(value) == target:
                return True
        return False

    candidates = [
        {"search": reference, "items_per_page": 50},
        {number_field: reference},
        {"reference": reference},
        {"vendor_reference": reference},
        {"filter": f"{number_field} eq '{reference}'"},
        {"filter": f"reference eq '{reference}'"},
        {"filter": f"vendor_reference eq '{reference}'"},
    ]
    for params in candidates:
        try:
            resp = requests.get(
                f"{SAGE_API_BASE}/{endpoint}",
                headers=_sage_headers(access_token, business_id),
                params=params,
                timeout=30,
            )
            if resp.status_code >= 400:
                continue
            items = resp.json().get("$items") or []
            for item in items:
                if isinstance(item, dict) and _matches(item):
                    sage_id = item.get("id")
                    if sage_id:
                        logger.info("Found existing Sage %s id %s for %s", endpoint, sage_id, reference)
                        return sage_id
        except Exception as exc:
            logger.info("find_sage_invoice_id failed for %s: %s", params, exc)
            continue
    return None


def post_purchase_invoice(invoice: InvoiceData, due_date: Optional[date] = None) -> Dict[str, Any]:
    business_id = _get_env("SAGE_BUSINESS_ID")
    contact_id = invoice.contact_id or _get_env("SAGE_CONTACT_ID")
    if not business_id or not contact_id:
        raise RuntimeError("Missing Sage business/contact configuration")

    access_token = _refresh_access_token()
    ledger_account_id = _get_ledger_account_id(invoice, access_token, business_id)
    if not ledger_account_id:
        raise RuntimeError("Missing Sage ledger account mapping")

    invoice_lines, net_amount, vat_amount, total_amount = _build_invoice_lines(
        invoice, ledger_account_id
    )
    due_date = due_date or _compute_due_date(invoice.invoice_date)

    if _already_exists(
        access_token,
        business_id,
        "purchase_invoices",
        invoice.supplier_reference,
        "invoice_number",
        contact_id,
    ):
        return {"status": "skipped", "reason": "already_exists", "number": invoice.supplier_reference}

    payload = {
        "purchase_invoice": {
            "contact_id": contact_id,
            "date": invoice.invoice_date.isoformat(),
            "due_date": due_date.isoformat(),
            "reference": invoice.supplier_reference,
            "invoice_number": invoice.supplier_reference,
            "vendor_reference": invoice.supplier_reference,
            "net_amount": net_amount,
            "tax_amount": vat_amount,
            "total_amount": total_amount,
            "invoice_lines": invoice_lines,
        }
    }

    resp = requests.post(
        f"{SAGE_API_BASE}/purchase_invoices",
        headers=_sage_headers(access_token, business_id),
        json=payload,
        timeout=30,
    )
    logger.info(
        "Sage purchase invoice POST: HTTP %s body_preview=%s",
        resp.status_code,
        (resp.text or "")[:500],
    )
    _raise_for_status_with_body(resp, "Sage purchase invoice")
    result = resp.json()
    # Immediately verify the invoice is retrievable by direct GET
    created_id = result.get("id") if isinstance(result, dict) else None
    if created_id:
        verify_resp = requests.get(
            f"{SAGE_API_BASE}/purchase_invoices/{created_id}",
            headers=_sage_headers(access_token, business_id),
            timeout=30,
        )
        logger.info(
            "Sage invoice verify GET %s: HTTP %s body_preview=%s",
            created_id,
            verify_resp.status_code,
            (verify_resp.text or "")[:200],
        )
    return result


def post_purchase_credit_note(invoice: InvoiceData, due_date: Optional[date] = None) -> Dict[str, Any]:
    business_id = _get_env("SAGE_BUSINESS_ID")
    contact_id = invoice.contact_id or _get_env("SAGE_CONTACT_ID")
    if not business_id or not contact_id:
        raise RuntimeError("Missing Sage business/contact configuration")

    access_token = _refresh_access_token()
    ledger_account_id = _get_ledger_account_id(invoice, access_token, business_id)
    if not ledger_account_id:
        raise RuntimeError("Missing Sage ledger account mapping")

    invoice_lines, net_amount, vat_amount, total_amount = _build_invoice_lines(
        invoice, ledger_account_id
    )
    due_date = due_date or _compute_due_date(invoice.invoice_date)

    if _already_exists(
        access_token,
        business_id,
        "purchase_credit_notes",
        invoice.supplier_reference,
        "credit_note_number",
        contact_id,
    ):
        return {"status": "skipped", "reason": "already_exists", "number": invoice.supplier_reference}

    payload = {
        "purchase_credit_note": {
            "contact_id": contact_id,
            "date": invoice.invoice_date.isoformat(),
            "due_date": due_date.isoformat(),
            "reference": invoice.supplier_reference,
            "credit_note_number": invoice.supplier_reference,
            "vendor_reference": invoice.supplier_reference,
            "net_amount": net_amount,
            "tax_amount": vat_amount,
            "total_amount": total_amount,
            "credit_note_lines": invoice_lines,
        }
    }

    resp = requests.post(
        f"{SAGE_API_BASE}/purchase_credit_notes",
        headers=_sage_headers(access_token, business_id),
        json=payload,
        timeout=30,
    )
    _raise_for_status_with_body(resp, "Sage purchase credit note")
    return resp.json()


def sage_invoice_exists(invoice: InvoiceData) -> bool:
    business_id = _get_env("SAGE_BUSINESS_ID")
    contact_id = invoice.contact_id or _get_env("SAGE_CONTACT_ID")
    if not business_id or not contact_id:
        raise RuntimeError("Missing Sage business/contact configuration")

    access_token = _refresh_access_token()
    if invoice.is_credit:
        return _already_exists(
            access_token,
            business_id,
            "purchase_credit_notes",
            invoice.supplier_reference,
            "credit_note_number",
            contact_id,
        )
    return _already_exists(
        access_token,
        business_id,
        "purchase_invoices",
        invoice.supplier_reference,
        "invoice_number",
        contact_id,
    )


def find_sage_invoice_id(supplier_reference: str, contact_id: Optional[str] = None) -> Optional[str]:
    """Search Sage purchase_invoices by supplier reference, return the Sage invoice ID or None."""
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing SAGE_BUSINESS_ID")
    access_token = _refresh_access_token()
    target = str(supplier_reference).strip().upper()
    params_list: list[dict] = [{"search": supplier_reference, "items_per_page": 50}]
    if contact_id:
        params_list.insert(0, {"contact_id": contact_id, "vendor_reference": supplier_reference, "items_per_page": 50})
        params_list.insert(1, {"contact_id": contact_id, "reference": supplier_reference, "items_per_page": 50})
    for params in params_list:
        try:
            resp = requests.get(
                f"{SAGE_API_BASE}/purchase_invoices",
                headers=_sage_headers(access_token, business_id),
                params=params,
                timeout=30,
            )
            if resp.status_code >= 400:
                continue
            for item in (resp.json().get("$items") or []):
                for field in ("vendor_reference", "reference", "invoice_number", "displayed_as"):
                    if str(item.get(field) or "").strip().upper() == target:
                        return item.get("id")
        except Exception:
            continue
    return None


def search_sage_contacts(query: str) -> list[dict]:
    """Search Sage contacts by name, return list of {id, name, reference}."""
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing SAGE_BUSINESS_ID")
    access_token = _refresh_access_token()
    resp = requests.get(
        f"{SAGE_API_BASE}/contacts",
        headers=_sage_headers(access_token, business_id),
        params={"search": query, "items_per_page": 20},
        timeout=30,
    )
    _raise_for_status_with_body(resp, "Sage contacts search")
    return [
        {"id": c.get("id"), "name": c.get("name"), "reference": c.get("reference")}
        for c in (resp.json().get("$items") or [])
    ]


def attach_pdf_to_sage(
    context_type: str,
    context_id: str,
    filename: str,
    pdf_bytes: bytes,
) -> Dict[str, Any]:
    if not pdf_bytes:
        raise RuntimeError("Missing PDF bytes for attachment")
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing Sage business configuration")

    context_type_name = _ATTACHMENT_CONTEXT_TYPES.get(context_type)
    if not context_type_name:
        raise RuntimeError(f"Unknown attachment context type: {context_type}")

    access_token = _refresh_access_token()
    context_type_id = _get_attachment_context_type_id(access_token, business_id, context_type_name)
    encoded = base64.b64encode(pdf_bytes).decode("utf-8")
    file_name = filename or "invoice.pdf"
    if not file_name.lower().endswith(".pdf"):
        file_name = f"{file_name}.pdf"

    payload = {
        "attachment": {
            "file": encoded,
            "file_name": file_name,
            "mime_type": "application/pdf",
            "description": "Uploaded via API",
            "file_extension": ".pdf",
            "attachment_context_id": context_id,
            "attachment_context_type_id": context_type_id,
        }
    }

    resp = requests.post(
        f"{SAGE_API_BASE}/attachments",
        headers=_sage_headers(access_token, business_id),
        json=payload,
        timeout=60,
    )
    resp.raise_for_status()
    return resp.json()


def list_attachments(context_type: str, context_id: str, limit: int = 20) -> Dict[str, Any]:
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing Sage business configuration")
    context_type_name = _ATTACHMENT_CONTEXT_TYPES.get(context_type)
    if not context_type_name:
        raise RuntimeError(f"Unknown attachment context type: {context_type}")

    access_token = _refresh_access_token()
    context_type_id = _get_attachment_context_type_id(access_token, business_id, context_type_name)
    resp = requests.get(
        f"{SAGE_API_BASE}/attachments",
        headers=_sage_headers(access_token, business_id),
        params={
            "attachment_context_id": context_id,
            "attachment_context_type_id": context_type_id,
            "items_per_page": limit,
        },
        timeout=30,
    )
    resp.raise_for_status()
    return resp.json()


def _get_attachment_context_type_id(
    access_token: str, business_id: str, context_type_name: str
) -> str:
    cached = _ATTACHMENT_CONTEXT_TYPE_IDS.get(context_type_name)
    if cached:
        return cached
    resp = requests.get(
        f"{SAGE_API_BASE}/attachment_context_types",
        headers=_sage_headers(access_token, business_id),
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    items = data.get("$items") or []
    for item in items:
        if not isinstance(item, dict):
            continue
        if item.get("id") == context_type_name or item.get("displayed_as") == context_type_name:
            ctx_id = item.get("id")
            if ctx_id:
                _ATTACHMENT_CONTEXT_TYPE_IDS[context_type_name] = ctx_id
                return ctx_id
    raise RuntimeError(f"Attachment context type not found: {context_type_name}")


def search_contacts(query: str, limit: int = 20) -> Dict[str, Any]:
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing Sage business configuration")

    access_token = _refresh_access_token()
    resp = requests.get(
        f"{SAGE_API_BASE}/contacts",
        headers=_sage_headers(access_token, business_id),
        params={"search": query, "items_per_page": limit},
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json()
    items = data.get("$items") or []
    simplified = []
    for item in items:
        if not isinstance(item, dict):
            continue
        simplified.append(
            {
                "id": item.get("id"),
                "displayed_as": item.get("displayed_as"),
                "name": item.get("name"),
                "reference": item.get("reference"),
                "email": item.get("email"),
            }
        )
    return {"count": len(simplified), "items": simplified}


def search_purchase_credit_notes(query: str, limit: int = 20) -> Dict[str, Any]:
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing Sage business configuration")

    access_token = _refresh_access_token()
    resp = requests.get(
        f"{SAGE_API_BASE}/purchase_credit_notes",
        headers=_sage_headers(access_token, business_id),
        params={"search": query, "items_per_page": limit},
        timeout=30,
    )
    _raise_for_status_with_body(resp, "Sage credit note search")
    data = resp.json() if resp.content else {}
    items = data.get("$items") or []
    simplified = []
    for item in items:
        if not isinstance(item, dict):
            continue
        simplified.append(
            {
                "id": item.get("id"),
                "displayed_as": item.get("displayed_as"),
                "reference": item.get("reference"),
                "vendor_reference": item.get("vendor_reference"),
                "date": item.get("date"),
                "total_amount": item.get("total_amount"),
            }
        )
    return {"count": len(simplified), "items": simplified}


def _count_endpoint(
    access_token: str,
    business_id: str,
    endpoint: str,
    date_from: str,
    date_to: str,
) -> int:
    params = {"from_date": date_from, "to_date": date_to, "items_per_page": 1}
    resp = requests.get(
        f"{SAGE_API_BASE}/{endpoint}",
        headers=_sage_headers(access_token, business_id),
        params=params,
        timeout=30,
    )
    resp.raise_for_status()
    data = resp.json() if resp.content else {}
    total = data.get("$total")
    if isinstance(total, int):
        return total
    if isinstance(total, str) and total.isdigit():
        return int(total)
    items = data.get("$items") or []
    return len(items)


def search_purchase_invoices_by_reference(reference: str) -> list[Dict[str, Any]]:
    """Return Sage purchase invoices matching the given reference string.

    Uses the same multi-strategy approach as _already_exists so that at least
    one query finds the invoice regardless of which field Sage indexed it under.
    """
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing Sage business configuration")
    access_token = _refresh_access_token()
    target = str(reference).strip().upper()

    def _norm(v: Any) -> str:
        return str(v).strip().upper()

    def _matches(item: Dict[str, Any]) -> bool:
        for key in ("reference", "vendor_reference", "invoice_number", "displayed_as"):
            val = item.get(key)
            if val and _norm(val) == target:
                return True
        return False

    strategies = [
        {"search": reference, "items_per_page": 50},
        {"reference": reference},
        {"vendor_reference": reference},
        {"filter": f"reference eq '{reference}'"},
        {"filter": f"vendor_reference eq '{reference}'"},
    ]
    seen_ids: set[str] = set()
    matched: list[Dict[str, Any]] = []
    for params in strategies:
        try:
            resp = requests.get(
                f"{SAGE_API_BASE}/purchase_invoices",
                headers=_sage_headers(access_token, business_id),
                params=params,
                timeout=30,
            )
            if resp.status_code >= 400:
                continue
            items = resp.json().get("$items") or []
            for item in items:
                if not isinstance(item, dict):
                    continue
                if _matches(item):
                    sid = item.get("id")
                    if sid and sid not in seen_ids:
                        seen_ids.add(sid)
                        matched.append(item)
        except Exception:
            continue
        if matched:
            break  # found at least one — no need to try more strategies
    return matched


def void_purchase_invoice(sage_id: str) -> Dict[str, Any]:
    """Void (delete) a Sage purchase invoice by its Sage ID."""
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing Sage business configuration")
    access_token = _refresh_access_token()
    resp = requests.delete(
        f"{SAGE_API_BASE}/purchase_invoices/{sage_id}",
        headers=_sage_headers(access_token, business_id),
        timeout=30,
    )
    if resp.status_code == 204:
        return {"status": "voided", "sage_id": sage_id}
    _raise_for_status_with_body(resp, f"Sage void purchase invoice {sage_id}")
    return resp.json()


def count_purchase_invoices(
    date_from: str, date_to: str, include_credits: bool = False
) -> Dict[str, Any]:
    business_id = _get_env("SAGE_BUSINESS_ID")
    if not business_id:
        raise RuntimeError("Missing Sage business configuration")

    access_token = _refresh_access_token()
    invoices = _count_endpoint(access_token, business_id, "purchase_invoices", date_from, date_to)
    credits = 0
    if include_credits:
        credits = _count_endpoint(
            access_token, business_id, "purchase_credit_notes", date_from, date_to
        )
    return {"invoices": invoices, "credits": credits, "total": invoices + credits}


# --- Read-only gateway (used by the yearend reconciliation project) ---------

# Sage resources that GET /sage/read may fetch. Read-only: the gateway never
# issues anything other than GET. Add a resource here only if it is safe to
# expose to any caller holding the basic-auth credentials.
SAGE_READ_ALLOWLIST = frozenset(
    {
        "bank_accounts",
        "bank_deposits",
        "bank_reconciliations",
        "bank_transfers",
        "contact_allocations",
        "contact_payments",
        "contacts",
        "financial_settings",
        "journal_codes",
        "journals",
        "ledger_accounts",
        "ledger_entries",
        "other_payments",
        "payment_methods",
        "purchase_credit_notes",
        "purchase_invoices",
        "sales_credit_notes",
        "sales_invoices",
        "tax_rates",
        "transaction_types",
        "transactions",
    }
)

_READ_PATH_RE = re.compile(r"^([a-z_]+)(?:/([A-Za-z0-9_-]{1,64}))?$")
_READ_RESERVED_PARAMS = frozenset({"path", "all_pages", "max_pages"})


def validate_read_path(path: str) -> str:
    """Return a normalised Sage path if it is an allowlisted read, else raise ValueError.

    Accepts "<resource>" or "<resource>/<id>". Rejects anything with extra
    segments, query strings, dots or unknown resources.
    """
    cleaned = (path or "").strip().strip("/")
    match = _READ_PATH_RE.match(cleaned)
    if not match:
        raise ValueError("path must be '<resource>' or '<resource>/<id>'")
    if match.group(1) not in SAGE_READ_ALLOWLIST:
        raise ValueError(f"resource '{match.group(1)}' is not in the read allowlist")
    return cleaned


def sage_read(
    path: str,
    params: Optional[Dict[str, Any]] = None,
    all_pages: bool = False,
    max_pages: int = 20,
) -> Dict[str, Any]:
    """GET an allowlisted Sage resource. With all_pages, follows $next and merges $items."""
    clean_path = validate_read_path(path)
    query = {k: v for k, v in (params or {}).items() if k not in _READ_RESERVED_PARAMS}
    if all_pages and "items_per_page" not in query and "/" not in clean_path:
        query["items_per_page"] = 200

    access_token = _refresh_access_token()
    business_id = _get_env("SAGE_BUSINESS_ID")
    headers = _sage_headers(access_token, business_id)

    url: Optional[str] = f"{SAGE_API_BASE}/{clean_path}"
    first: Optional[Dict[str, Any]] = None
    items: list[Any] = []
    pages = 0
    max_pages = max(1, min(int(max_pages), 50))
    while url and pages < max_pages:
        resp = requests.get(url, headers=headers, params=query, timeout=30)
        pages += 1
        if resp.status_code >= 400:
            return {
                "status": "error",
                "http_status": resp.status_code,
                "body": resp.text[:1000],
                "path": clean_path,
            }
        data = resp.json()
        if first is None:
            first = data
        if not all_pages or "$items" not in data:
            return {"status": "ok", "path": clean_path, "pages": pages, "data": data}
        items.extend(data.get("$items") or [])
        nxt = data.get("$next")
        url = f"{SAGE_API_BASE}{nxt}" if nxt and nxt.startswith("/") else nxt
        query = None  # $next already carries the query string

    return {
        "status": "ok",
        "path": clean_path,
        "pages": pages,
        "truncated": bool(url),
        "total": (first or {}).get("$total"),
        "count": len(items),
        "items": items,
    }


# --- Bank entries (used by yearend reconciliation; each post needs the user's OK) ---
#
# Specific write operations, not a generic pass-through. Every function:
#   * defaults to dry_run=True, returning the Sage payload without posting;
#   * refuses to post if an entry with the same bank account, date, amount and
#     reference already exists (so re-running a batch can't double-post).

NO_VAT_TAX_RATE_ID = "GB_NO_TAX"


def _money(value: Any) -> float:
    amount = round(float(value), 2)
    if amount <= 0:
        raise ValueError(f"amount must be positive, got {value}")
    return amount


def _existing_entries(
    access_token: str,
    business_id: str,
    resource: str,
    on_date: str,
    params: Optional[Dict[str, Any]] = None,
) -> list[Dict[str, Any]]:
    resp = requests.get(
        f"{SAGE_API_BASE}/{resource}",
        headers=_sage_headers(access_token, business_id),
        params={"from_date": on_date, "to_date": on_date, "attributes": "all",
                "items_per_page": 200, **(params or {})},
        timeout=30,
    )
    _raise_for_status_with_body(resp, f"Sage {resource} duplicate check")
    return [it for it in resp.json().get("$items") or [] if isinstance(it, dict)]


def _same(it: Dict[str, Any], amount_field: str, amount: float, reference: str) -> bool:
    return (
        round(float(it.get(amount_field) or 0), 2) == amount
        and (it.get("reference") or "").strip() == reference.strip()
    )


def _post(access_token: str, business_id: str, resource: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    resp = requests.post(
        f"{SAGE_API_BASE}/{resource}",
        headers=_sage_headers(access_token, business_id),
        json=payload,
        timeout=30,
    )
    logger.info("Sage %s POST: HTTP %s body_preview=%s", resource, resp.status_code, (resp.text or "")[:500])
    _raise_for_status_with_body(resp, f"Sage {resource}")
    return resp.json()


def post_bank_transfer(
    from_bank_account_id: str,
    to_bank_account_id: str,
    on_date: date,
    amount: Any,
    reference: str,
    description: str = "",
    dry_run: bool = True,
) -> Dict[str, Any]:
    amount = _money(amount)
    if from_bank_account_id == to_bank_account_id:
        raise ValueError("from and to bank accounts must differ")
    payload = {
        "bank_transfer": {
            "from_bank_account_id": from_bank_account_id,
            "to_bank_account_id": to_bank_account_id,
            "date": on_date.isoformat(),
            "amount": amount,
            "reference": reference,
            "description": description or reference,
        }
    }
    if dry_run:
        return {"status": "dry_run", "payload": payload}
    business_id = _get_env("SAGE_BUSINESS_ID")
    access_token = _refresh_access_token()
    for it in _existing_entries(access_token, business_id, "bank_transfers", on_date.isoformat()):
        if (_same(it, "amount", amount, reference)
                and (it.get("from_bank_account") or {}).get("id") == from_bank_account_id
                and (it.get("to_bank_account") or {}).get("id") == to_bank_account_id):
            return {"status": "skipped", "reason": "already_exists", "id": it.get("id")}
    return {"status": "posted", "result": _post(access_token, business_id, "bank_transfers", payload)}


def post_bank_entry(
    kind: str,
    bank_account_id: str,
    on_date: date,
    reference: str,
    lines: list[Dict[str, Any]],
    contact_id: Optional[str] = None,
    dry_run: bool = True,
) -> Dict[str, Any]:
    """A bank payment or receipt split across nominal codes (Sage other_payments).

    lines: [{"nominal_code": 7606, "amount": 81.96, "details": "...",
             "tax_rate_id": optional, "tax_amount": optional}]
    amount is the gross line total. Without tax_rate_id the line is No VAT.
    """
    if kind not in ("payment", "receipt"):
        raise ValueError("kind must be 'payment' or 'receipt'")
    if not lines:
        raise ValueError("at least one line is required")
    business_id = _get_env("SAGE_BUSINESS_ID")
    access_token = None if dry_run else _refresh_access_token()

    payment_lines = []
    for line in lines:
        gross = _money(line["amount"])
        tax = round(float(line.get("tax_amount") or 0), 2)
        if tax and not line.get("tax_rate_id"):
            raise ValueError("tax_amount given without tax_rate_id")
        if tax < 0 or tax >= gross:
            raise ValueError(f"bad tax_amount {tax} for line amount {gross}")
        details = line.get("details") or reference
        if len(details) > 50:
            raise ValueError(f"line details over Sage's 50-character limit: {details!r}")
        code = int(line["nominal_code"])
        ledger_id = (
            _lookup_ledger_account_id(access_token, business_id, code) if access_token else f"<{code}>"
        )
        if not ledger_id:
            raise ValueError(f"no Sage ledger account with nominal code {code}")
        payment_lines.append(
            {
                "ledger_account_id": ledger_id,
                "details": details,
                "net_amount": round(gross - tax, 2),
                "tax_amount": tax,
                "total_amount": gross,
                "tax_rate_id": line.get("tax_rate_id") or NO_VAT_TAX_RATE_ID,
            }
        )
    total = round(sum(l["total_amount"] for l in payment_lines), 2)
    body: Dict[str, Any] = {
        "transaction_type_id": "OTHER_PAYMENT" if kind == "payment" else "OTHER_RECEIPT",
        "bank_account_id": bank_account_id,
        "date": on_date.isoformat(),
        "reference": reference,
        "total_amount": total,
        "net_amount": round(sum(l["net_amount"] for l in payment_lines), 2),
        "tax_amount": round(sum(l["tax_amount"] for l in payment_lines), 2),
        "payment_lines": payment_lines,
    }
    if contact_id:
        body["contact_id"] = contact_id
    payload = {"other_payment": body}
    if dry_run:
        return {"status": "dry_run", "payload": payload}
    for it in _existing_entries(access_token, business_id, "other_payments", on_date.isoformat(),
                                {"bank_account_id": bank_account_id}):
        if _same(it, "total_amount", total, reference):
            return {"status": "skipped", "reason": "already_exists", "id": it.get("id")}
    return {"status": "posted", "result": _post(access_token, business_id, "other_payments", payload)}


def post_supplier_payment(
    bank_account_id: str,
    contact_id: str,
    on_date: date,
    amount: Any,
    reference: str,
    allocations: list[Dict[str, Any]],
    dry_run: bool = True,
    on_account: bool = False,
    refund: bool = False,
) -> Dict[str, Any]:
    """Pay existing purchase invoices: allocations [{"invoice_id": ..., "amount": ...}] must sum to amount.

    With on_account=True and no allocations, the payment is left unallocated on the
    supplier's account (e.g. a utility DD that doesn't match a single bill).
    With refund=True it is money back from the supplier into the bank (VENDOR_REFUND),
    e.g. to reverse a payment that never left the bank when the original is locked.
    """
    amount = _money(amount)
    allocated = [
        {"artefact_id": a["invoice_id"], "amount": _money(a["amount"])} for a in allocations
    ]
    if on_account:
        if allocated:
            raise ValueError("an on-account payment can't have allocations")
    elif round(sum(a["amount"] for a in allocated), 2) != amount:
        raise ValueError("allocations must add up to the payment amount")
    payload = {
        "contact_payment": {
            "transaction_type_id": "VENDOR_REFUND" if refund else "VENDOR_PAYMENT",
            "contact_id": contact_id,
            "bank_account_id": bank_account_id,
            "date": on_date.isoformat(),
            "total_amount": amount,
            "reference": reference,
            **({"allocated_artefacts": allocated} if allocated else {}),
        }
    }
    if dry_run:
        return {"status": "dry_run", "payload": payload}
    business_id = _get_env("SAGE_BUSINESS_ID")
    access_token = _refresh_access_token()
    for it in _existing_entries(access_token, business_id, "contact_payments", on_date.isoformat(),
                                {"contact_id": contact_id, "bank_account_id": bank_account_id}):
        if _same(it, "total_amount", amount, reference):
            return {"status": "skipped", "reason": "already_exists", "id": it.get("id")}
    return {"status": "posted", "result": _post(access_token, business_id, "contact_payments", payload)}


def post_supplier_allocation(
    contact_id: str,
    on_date: date,
    artefacts: list[Dict[str, Any]],
    dry_run: bool = True,
) -> Dict[str, Any]:
    """Match a supplier's existing items against each other (VENDOR_ALLOCATION); no money moves.

    artefacts: [{"artefact_id": ..., "amount": ...}] with invoices positive and credit notes /
    payments on account (their payment_on_account id) negative. They must net to zero.
    """
    allocated = [{"artefact_id": str(a["artefact_id"]), "amount": round(float(a["amount"]), 2)} for a in artefacts]
    if any(a["amount"] == 0 for a in allocated):
        raise ValueError("allocated amounts can't be zero")
    if len(allocated) < 2:
        raise ValueError("an allocation needs at least two items")
    if not all(a["artefact_id"] for a in allocated):
        raise ValueError("every item needs an artefact_id")
    if round(sum(a["amount"] for a in allocated), 2) != 0:
        raise ValueError("allocated amounts must net to zero")
    payload = {
        "contact_allocation": {
            "transaction_type_id": "VENDOR_ALLOCATION",
            "contact_id": contact_id,
            "date": on_date.isoformat(),
            "allocated_artefacts": allocated,
        }
    }
    if dry_run:
        return {"status": "dry_run", "payload": payload}
    business_id = _get_env("SAGE_BUSINESS_ID")
    access_token = _refresh_access_token()
    return {"status": "posted", "result": _post(access_token, business_id, "contact_allocations", payload)}
