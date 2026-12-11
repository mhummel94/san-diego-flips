"""
PropertyRadar API calls + transfer-extraction logic
---------------------------------------------------
Moved out of main.py unchanged so the webhook flows (flows.py) can be
tested without FastAPI. Both paid calls below spend PropertyRadar money
every time they run.

Transfer-extraction logic is identical to propertyradar_transaction_pull.py,
validated against the Foxwood test case. Keep the two in sync if either is
updated.
"""

import os

import requests

PROPERTYRADAR_API_KEY = os.environ.get("PROPERTYRADAR_API_KEY", "")
BASE_URL = "https://api.propertyradar.com/v1/properties"

# Only mapping types actually confirmed in our real data so far. Anything
# else passes through as PropertyRadar's raw PType value rather than
# guessing at an abbreviation we've never verified.
PTYPE_TO_ABBREVIATION = {
    "Single Family": "SFR",
    "Condominium": "CND",
}


def pr_headers():
    return {"Authorization": f"Bearer {PROPERTYRADAR_API_KEY}", "Accept": "application/json"}


def to_num_or_none(v):
    if v is None or v == "":
        return None
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def fetch_property_specs(radar_id):
    """
    Real, paid call (Purchase=1, charged per record returned) to
    PropertyRadar's single-property lookup endpoint. Fetches fields that
    are NOT reliably present in the webhook's own "New Match" payload:
    property type, pool, lot size, garage size, stories, and APN. APN rides
    along on this same call (PropertyRadar charges per record, not per
    field), so capturing it adds no extra PropertyRadar call.
    """
    url = f"{BASE_URL}/{radar_id}"
    params = {"Fields": "PType,Pool,LotSize,GarageSize,Stories,APN", "Purchase": 1}

    try:
        resp = requests.get(url, headers=pr_headers(), params=params, timeout=20)
    except requests.exceptions.RequestException as e:
        print(f"  [network error fetching specs for {radar_id}] {e}")
        return {}

    if resp.status_code != 200:
        print(f"  [error {resp.status_code} fetching specs for {radar_id}] {resp.text[:200]}")
        return {}

    results = resp.json().get("results", [])
    if not results:
        return {}

    raw = results[0]
    ptype_raw = raw.get("PType")
    pool_raw = raw.get("Pool")

    return {
        "property_type": PTYPE_TO_ABBREVIATION.get(ptype_raw, ptype_raw),
        "pool": "Yes" if pool_raw == 1 else "No" if pool_raw == 0 else None,
        "lot_sqft": to_num_or_none(raw.get("LotSize")),
        "garage": to_num_or_none(raw.get("GarageSize")),
        "stories": to_num_or_none(raw.get("Stories")),
        "apn": (raw.get("APN") or "").strip() or None,
    }


def is_ownership_transfer(txn):
    doc_type = (txn.get("DocTypeUI") or "")
    purpose = (txn.get("Purpose") or "")
    amount = txn.get("Amount")
    grantor = (txn.get("Grantor") or "").strip().upper()
    grantee = (txn.get("Grantee") or "").strip().upper()

    if doc_type.startswith("- "):
        return False
    if doc_type == "Loan":
        return False
    if "Deed" not in doc_type and doc_type not in ("Certificate of Title", "Exchange", "Conveyance"):
        return False
    if not amount:
        return False
    try:
        if float(amount) <= 0:
            return False
    except (TypeError, ValueError):
        return False
    if grantor and grantor == grantee:
        return False
    if purpose.startswith("NonMarket") or purpose.startswith("Non-Market"):
        return False
    return True


def top_two_transfers(transactions):
    transfers = [t for t in transactions if is_ownership_transfer(t)]
    transfers.sort(key=lambda t: t.get("RecDate") or "", reverse=True)
    return transfers[:2]


def fetch_transactions(radar_id):
    """Live call, Purchase=1 — this spends money each time it runs."""
    url = f"{BASE_URL}/{radar_id}/transactions"
    params = {"Filter": "All", "Purchase": 1}
    resp = requests.get(url, headers=pr_headers(), params=params, timeout=20)
    resp.raise_for_status()
    return resp.json().get("results", [])
