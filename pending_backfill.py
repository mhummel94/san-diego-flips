"""
One-off load of properties ALREADY on the active or pending Dynamic List
--------------------------------------------------------------------------
PropertyRadar's "New Match" webhook only fires for properties that join the
list after Automations are turned on. Run this once to bring in everything
that was already pending, using a CSV export of the list.

Each property goes through exactly the same code as the live webhook
(flows.handle_pipeline_webhook), so the same paid calls, ledger and skip rules
apply: anything already tracked, already paid for, or already in our sold
data is skipped before any money is spent. With --list pending, a property
already tracked as listed is moved to under_contract for free.

Use --list active for the active list's export (default: pending).

Run locally from this folder (reads .env like phase1_backfill.py does).
Run migrations/003_pending_flips.sql in Supabase FIRST.

  python pending_backfill.py --csv PendingExport.csv
      DRY RUN: shows which CSV columns were recognised, and how many
      properties would be PURCHASED vs skipped. Costs nothing.

  python pending_backfill.py --csv PendingExport.csv --commit --limit 3
      PAID: process 3 properties (2 PropertyRadar calls each), then check
      them in Supabase before running the rest.

  python pending_backfill.py --csv PendingExport.csv --commit
      PAID: everything not yet processed. Safe to re-run.
"""

import argparse
import csv
import os
import sys

from dotenv import load_dotenv
from supabase import create_client

load_dotenv()

import propertyradar as pr  # noqa: E402  (reads PROPERTYRADAR_API_KEY at import)
from flows import handle_pipeline_webhook  # noqa: E402
from mls import RealtyfeedClient, enrich_pending  # noqa: E402

# PropertyRadar export header -> webhook payload key. Several spellings are
# accepted because export column names depend on the columns you picked.
COLUMN_CANDIDATES = {
    "RadarID": ["Radar ID", "RadarID"],
    "Address": ["Address", "Site Address", "Property Address"],
    "City": ["City", "Site City"],
    "State": ["State", "Site State"],
    "ZipFive": ["ZIP", "Zip", "Site ZIP", "Site Zip", "ZipFive", "Zip Code"],
    "SqFt": ["Sq Ft", "SqFt", "Square Feet", "Building Sq Ft"],
    "YearBuilt": ["Year Built", "YearBuilt", "Yr Built"],
    "Beds": ["Beds", "Bedrooms"],
    "Baths": ["Baths", "Bathrooms"],
    "APN": ["APN"],
}


def map_columns(headers):
    found = {}
    lower = {h.strip().lower(): h for h in headers}
    for key, options in COLUMN_CANDIDATES.items():
        for o in options:
            if o.lower() in lower:
                found[key] = lower[o.lower()]
                break
    return found


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--csv", required=True)
    p.add_argument("--list", choices=["pending", "active"], default="pending",
                   help="Which Dynamic List the CSV was exported from")
    p.add_argument("--limit", type=int)
    p.add_argument("--commit", action="store_true")
    args = p.parse_args()

    url, key = os.environ.get("SUPABASE_URL"), os.environ.get("SUPABASE_SERVICE_KEY")
    if not url or not key:
        sys.exit("ERROR: SUPABASE_URL / SUPABASE_SERVICE_KEY not found in .env")
    if args.commit and not pr.PROPERTYRADAR_API_KEY:
        sys.exit("ERROR: PROPERTYRADAR_API_KEY not set in .env")
    sb = create_client(url, key)

    with open(args.csv, newline="", encoding="utf-8-sig") as f:
        reader = csv.DictReader(f)
        cols = map_columns(reader.fieldnames or [])
        rows = list(reader)

    print("Columns recognised:")
    for k in COLUMN_CANDIDATES:
        print(f"  {k:<10} <- {cols.get(k, '(not found)')}")
    if "RadarID" not in cols:
        sys.exit("ERROR: no 'Radar ID' column in the CSV - add it to the export and try again.")

    payloads = []
    for r in rows:
        pl = {k: (r.get(col) or "").strip() or None for k, col in cols.items()}
        if pl.get("RadarID"):
            payloads.append(pl)

    ledger = {x["radar_id"] for x in sb.table("processed_pending_radar_ids").select("radar_id").execute().data or []}
    existing = {}
    ids = [pl["RadarID"] for pl in payloads]
    for i in range(0, len(ids), 200):
        for x in sb.table("properties").select("radar_id, source_list, status").in_("radar_id", ids[i:i + 200]).execute().data or []:
            existing[x["radar_id"]] = x

    pipeline = ("active", "pending")
    tracked = {rid for rid, x in existing.items() if x.get("source_list") in pipeline}
    to_buy = [pl for pl in payloads if pl["RadarID"] not in ledger and
              (pl["RadarID"] not in existing or existing[pl["RadarID"]].get("source_list") in pipeline)]
    to_process = [pl for pl in payloads if pl["RadarID"] in tracked or pl in to_buy]
    print(f"\nProperties in CSV:               {len(payloads)}")
    print(f"  already tracked (free update): {sum(1 for pl in payloads if pl['RadarID'] in tracked)}")
    print(f"  already in sold data (skip):   {sum(1 for pl in payloads if pl['RadarID'] in existing and pl['RadarID'] not in tracked)}")
    print(f"  would be PURCHASED:            {len(to_buy)}  (2 PropertyRadar calls each)")
    if args.limit:
        to_buy = to_buy[: args.limit]
        to_process = [pl for pl in to_process if pl["RadarID"] in tracked or pl in to_buy]

    if not args.commit:
        print("\nDry run - re-run with --commit to purchase.")
        return

    client = RealtyfeedClient()
    tally = {}
    for i, pl in enumerate(to_process, 1):
        try:
            result = handle_pipeline_webhook(sb, pr, pl, args.list)
        except Exception as e:
            print(f"  [{i}/{len(to_process)}] {pl['RadarID']} ERROR {e}")
            tally["error"] = tally.get("error", 0) + 1
            continue
        st = result["status"]
        line = f"  [{i}/{len(to_process)}] {pl['RadarID']} {pl.get('Address') or '':<30.30} {st}"
        if result["record"] and client.configured:
            m = enrich_pending(sb, client, result["record"])
            line += f"  MLS={m.get('pending_mls_status')} contract={m.get('pending_contract_date')}"
        print(line)
        tally[st] = tally.get(st, 0) + 1

    print("\nDone:", tally)


if __name__ == "__main__":
    main()
