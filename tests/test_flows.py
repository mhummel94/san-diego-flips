"""Run with:  python -m pytest tests/  (or: python tests/test_flows.py)
Webhook / pending flows against an in-memory fake Supabase and fake APIs."""
import os, sys
from datetime import datetime, timedelta
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from fake_supabase import FakeSupabase, FakePR, FakeMLS, deed
from flows import (handle_sold_webhook, handle_pending_webhook, recheck_pending,
                   prune_old_properties, log_webhook_event)
from mls import enrich_pending, build_pending_chain, next_pending_status, status_group

APN = "157-791-64-00"
PAYLOAD = {"RadarID": "P1", "Address": "123 MAIN ST", "City": "SAN DIEGO", "State": "CA",
           "ZipFive": "92104", "SqFt": 1500, "YearBuilt": 1955, "Beds": 3, "Baths": 2}

BEFORE = [deed("2019-05-01", 600_000, "OLD OWNER", "ESTATE"),
          deed("2026-06-10", 800_000, "ESTATE", "FLIPPER LLC")]            # flipper bought Jun 10
AFTER = BEFORE + [deed("2026-12-01", 1_100_000, "FLIPPER LLC", "END BUYER")]  # resale recorded Dec 1


def L(key, lid, on, status, off=None, contract=None, close=None, olp=None, lp=None, cp=None, dom=None):
    return {"ListingKey": key, "ListingId": lid, "OnMarketDate": on, "OffMarketDate": off,
            "PurchaseContractDate": contract, "CloseDate": close, "OriginalListPrice": olp,
            "ListPrice": lp, "ClosePrice": cp, "DaysOnMarket": dom, "StandardStatus": status,
            "RFTransactionType": "For Sale"}

PENDING_LISTING = [
    L("0", "FIX", "2026-04-01", "Closed", contract="2026-05-01", close="2026-06-09", olp=850_000, cp=800_000),  # fixer sale - excluded
    L("1", "A", "2026-10-01", "Pending", contract="2026-10-21", olp=1_150_000, lp=1_125_000),
]


# ---------------- pure pending-chain logic ----------------

def test_status_groups():
    assert status_group("ActiveUnderContract") == "pending"
    assert status_group("Active Under Contract") == "pending"
    assert status_group("Coming Soon") == "active"
    assert status_group("Canceled") == "off_market"

def test_pending_chain_basic():
    s, ls = build_pending_chain(PENDING_LISTING, "2026-06-10")
    assert s["pending_mls_status"] == "pending"
    assert s["pending_contract_date"] == "2026-10-21"
    assert s["pending_days_to_contract"] == 20
    assert s["pending_list_price"] == 1_125_000 and s["pending_highest_list_price"] == 1_150_000
    assert [l["in_chain"] for l in ls] == [False, True]

def test_pending_chain_merges_relist():
    raws = [L("1", "A", "2026-08-01", "Expired", off="2026-09-01", olp=1_250_000),
            L("2", "B", "2026-09-15", "Pending", contract="2026-10-05", olp=1_150_000, lp=1_150_000)]
    s, _ = build_pending_chain(raws, "2026-06-10")
    assert s["pending_listing_count"] == 2
    assert s["pending_days_to_contract"] == 31 + 20      # Aug1->Sep1, then Sep15->Oct5; gap excluded
    assert s["pending_highest_list_price"] == 1_250_000

def test_pending_chain_duplicate_records_take_most_advanced_status():
    raws = [L("1", "A", "2026-10-01", "Active", olp=1e6, lp=1e6),
            L("1b", "A", "2026-10-01", "Pending", contract="2026-10-11", olp=1e6, lp=1e6)]
    s, _ = build_pending_chain(raws, "2026-06-10")
    assert s["pending_mls_status"] == "pending" and s["pending_days_to_contract"] == 10

def test_pending_chain_no_listing_after_purchase():
    s, _ = build_pending_chain([PENDING_LISTING[0]], "2026-06-10")
    assert s["pending_mls_status"] == "no_listing_after_purchase"

def test_status_transitions():
    assert next_pending_status("under_contract", "off_market", False) == "fell_through"
    assert next_pending_status("under_contract", "active", True) == "fell_through"
    assert next_pending_status("under_contract", "active", False) == "under_contract"   # feed lag
    assert next_pending_status("fell_through", "pending", True) == "under_contract"     # back in escrow
    assert next_pending_status("under_contract", "closed", True) == "under_contract"    # wait for sold list
    assert next_pending_status("fell_through", "not_found", True) == "fell_through"


# ---------------- webhook flows ----------------

def test_pending_then_sold_promotes_in_place():
    sb = FakeSupabase()
    pr = FakePR(transfers={"P1": BEFORE})
    r = handle_pending_webhook(sb, pr, PAYLOAD)
    row = sb.row("P1")
    assert r["status"] == "under_contract" and row["source_list"] == "pending"
    assert row["prior_transfer_date"] == "2026-06-10" and row["prior_price"] == 800_000
    assert row.get("latest_transfer_date") is None
    assert pr.calls == [("transactions", "P1"), ("specs", "P1")]

    enrich_pending(sb, FakeMLS({APN: PENDING_LISTING}), row)
    row = sb.row("P1")
    assert row["pending_contract_date"] == "2026-10-21"
    assert row["projected_spread_amount"] == 325_000 and row["projected_spread_pct"] == 40.62

    # Sold list fires later - even if this RadarID were in the sold ledger
    sb.table("processed_radar_ids").upsert({"radar_id": "P1", "last_status": "complete"}).execute()
    pr.transfers["P1"] = AFTER
    pr.calls.clear()
    r = handle_sold_webhook(sb, pr, PAYLOAD)
    row = sb.row("P1")
    assert r["promoted"] and r["status"] == "complete"
    assert pr.calls == [("transactions", "P1")]                 # specs call skipped
    assert row["latest_price"] == 1_100_000 and row["prior_price"] == 800_000
    assert row["spread_amount"] == 300_000 and row["days_held"] == 174
    assert row["pending_contract_date"] == "2026-10-21"          # pending numbers kept
    assert row["sold_promoted_at"] and row["apn"] == APN and row["lot_sqft"] == 6000.0

    # A resend of the sold webhook is now skipped with no charge
    pr.calls.clear()
    assert handle_sold_webhook(sb, pr, PAYLOAD)["status"] == "skipped_already_processed"
    assert pr.calls == []

def test_pending_resend_is_free():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": BEFORE})
    handle_pending_webhook(sb, pr, PAYLOAD)
    pr.calls.clear()
    assert handle_pending_webhook(sb, pr, PAYLOAD)["status"] == "skipped_already_processed"
    assert pr.calls == []

def test_pending_never_overwrites_sold_data():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": AFTER})
    handle_sold_webhook(sb, pr, PAYLOAD)
    pr.calls.clear()
    r = handle_pending_webhook(sb, pr, PAYLOAD)
    assert r["status"] == "skipped_already_in_sold_data" and pr.calls == []
    assert sb.row("P1")["status"] == "complete" and sb.row("P1")["source_list"] == "sold"

def test_sold_only_flow_unchanged():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": AFTER})
    r = handle_sold_webhook(sb, pr, PAYLOAD)
    assert r["status"] == "complete" and not r["promoted"]
    assert pr.calls == [("transactions", "P1"), ("specs", "P1")]
    assert sb.tables["processed_radar_ids"][("P1",)]["last_status"] == "complete"

def test_promotion_failure_keeps_under_contract_and_no_ledger():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": BEFORE})
    handle_pending_webhook(sb, pr, PAYLOAD)
    def boom(rid): raise RuntimeError("PR down")
    pr.fetch_transactions = boom
    try:
        handle_sold_webhook(sb, pr, PAYLOAD); assert False
    except RuntimeError:
        pass
    assert sb.row("P1")["status"] == "under_contract"
    assert ("P1",) not in sb.tables["processed_radar_ids"]

def test_pending_error_then_retry():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": BEFORE})
    real = pr.fetch_transactions
    pr.fetch_transactions = lambda rid: (_ for _ in ()).throw(RuntimeError("timeout"))
    try:
        handle_pending_webhook(sb, pr, PAYLOAD); assert False
    except RuntimeError:
        pass
    assert sb.row("P1")["status"] == "error" and ("P1",) not in sb.tables["processed_pending_radar_ids"]
    pr.fetch_transactions = real
    assert handle_pending_webhook(sb, pr, PAYLOAD)["status"] == "under_contract"

def test_recheck_fell_through_and_revives():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": BEFORE})
    handle_pending_webhook(sb, pr, PAYLOAD)
    mls = FakeMLS({APN: PENDING_LISTING})
    recheck_pending(sb, mls)
    assert sb.row("P1")["status"] == "under_contract"

    # Escrow cancels, back on market
    mls.by_apn[APN] = [PENDING_LISTING[0],
                       L("1", "A", "2026-10-01", "Active", olp=1_150_000, lp=1_099_000)]
    recheck_pending(sb, mls)
    assert sb.row("P1")["status"] == "fell_through" and sb.row("P1")["fell_through_at"]

    # New buyer
    mls.by_apn[APN][1]["StandardStatus"] = "Pending"
    mls.by_apn[APN][1]["PurchaseContractDate"] = "2026-11-20"
    recheck_pending(sb, mls)
    row = sb.row("P1")
    assert row["status"] == "under_contract" and row["fell_through_at"] is None
    assert row["pending_contract_date"] == "2026-11-20"

def test_prune_pending_after_60_days_only():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": BEFORE, "P2": BEFORE, "P3": BEFORE})
    old = (datetime.utcnow() - timedelta(days=61)).isoformat()
    for rid in ("P1", "P2", "P3"):
        handle_pending_webhook(sb, pr, {**PAYLOAD, "RadarID": rid})
    sb.row("P1")["created_at"] = old                     # stale, never sold -> delete
    sb.row("P2")["created_at"] = old                     # stale but fell through -> keep (18-month rule)
    sb.row("P2")["status"] = "fell_through"
    sb.row("P2")["updated_at"] = datetime.utcnow().isoformat()
    pr.transfers["P3"] = AFTER                           # promoted to sold -> keep
    handle_sold_webhook(sb, pr, {**PAYLOAD, "RadarID": "P3"})
    sb.row("P3")["created_at"] = old
    log_webhook_event(sb, "pending", PAYLOAD)
    list(sb.tables["webhook_events"].values())[0]["received_at"] = (datetime.utcnow() - timedelta(days=91)).isoformat()

    counts = prune_old_properties(sb)
    assert sb.row("P1") is None and sb.row("P2") is not None and sb.row("P3") is not None
    assert counts["pending_expired"] == 1 and counts["webhook_events"] == 1
    assert ("P1",) in sb.tables["processed_pending_radar_ids"]   # ledger is permanent

def test_pruned_pending_then_sold_still_processes():
    sb, pr = FakeSupabase(), FakePR(transfers={"P1": BEFORE})
    handle_pending_webhook(sb, pr, PAYLOAD)
    del sb.tables["properties"][("P1",)]                 # pruned at 60 days
    pr.transfers["P1"] = AFTER
    r = handle_sold_webhook(sb, pr, PAYLOAD)
    assert r["status"] == "complete" and sb.row("P1")["source_list"] == "sold"


if __name__ == "__main__":
    for name, fn in list(globals().items()):
        if name.startswith("test_"):
            fn(); print("PASS", name)
