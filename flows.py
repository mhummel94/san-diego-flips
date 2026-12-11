"""
Webhook flows, daily pipeline re-check, and retention
------------------------------------------------------
Everything that decides WHAT to do with a webhook lives here, with the
Supabase client (`sb`) and the PropertyRadar module (`pr`) passed in, so it
can be tested without FastAPI or a real database (tests/test_flows.py).
main.py only handles HTTP, auth and scheduling.

THREE PROPERTYRADAR LISTS, ONE ROW PER PROPERTY
  Sold list    -> POST /webhook/propertyradar          -> handle_sold_webhook
  Active list  -> POST /webhook/propertyradar/active   -> handle_pipeline_webhook(stage="active")
  Pending list -> POST /webhook/propertyradar/pending  -> handle_pipeline_webhook(stage="pending")

  A flip that hasn't sold yet is stored with the flipper's purchase in
  prior_* and one of these statuses (mls.PIPELINE_STATUSES):

      listed  ->  under_contract  ->  complete (sold)
         |              |
      delisted      fell_through

  - Active list creates a row as `listed`; pending list as `under_contract`.
  - A pending-list webhook for a row that is listed / delisted / fell_through
    moves it to under_contract with NO paid call (we already have it).
  - The daily MLS re-check (free) moves rows between stages too, in case a
    list misses a change.
  - When the sold list matches any of these rows it is PROMOTED in place to
    status = 'complete' (one more paid transactions pull for the recorded
    resale; the paid specs call is skipped because the row already has
    APN/type/pool/lot/garage/stories).

PAID-CALL SAFEGUARDS (never pay twice for the same stage)
  processed_radar_ids          SOLD-stage ledger (unchanged, permanent)
  processed_pending_radar_ids  ACTIVE/PENDING ledger (permanent; one paid
                               pull per property, whichever list sends it first)
  The one deliberate exception: a sold webhook for a row that is currently in
  a pipeline status is allowed through even if the RadarID is in the sold
  ledger (e.g. a house flipped years ago, now re-flipping). That costs at
  most one sold pull per row, because promotion changes the status to
  'complete'.

  An active/pending webhook for a property we already have from the SOLD
  list is skipped before any paid call, so it can never overwrite a
  recorded flip.

RETENTION (prune_old_properties, daily)
  listed          kept while the MLS still shows the listing active; deleted
                  60 days after entering the stage if the MLS never confirms it
  under_contract  deleted 60 days after the contract date (or after entering
                  the stage if there's no MLS contract date) if it never sells
  delisted        deleted 60 days after the listing ended
  fell_through    kept 18 months (normal rule)
"""

from datetime import datetime, timedelta

from mls import enrich_pending, parse_date, PIPELINE_STATUSES

RETENTION_MONTHS = 18            # sold data (unchanged)
STAGE_RETENTION_DAYS = 60        # see RETENTION above
RECHECK_ENDED_DAYS = 60          # keep re-checking fell_through / delisted rows this long (they may relist)
WEBHOOK_EVENT_RETENTION_DAYS = 90
PENDING_RETENTION_DAYS = STAGE_RETENTION_DAYS  # backwards-compatible name

PIPELINE_SOURCES = ("active", "pending")
INITIAL_STATUS = {"active": "listed", "pending": "under_contract"}
FAILED_STATUSES = ("pending", "error", "no_transfers_found", "partial_one_transfer")
PENDING_STATUSES = PIPELINE_STATUSES  # backwards-compatible name

# Columns reused from a pipeline row so promotion can skip the paid specs call
SPEC_COLUMNS = ("property_type", "pool", "lot_sqft", "garage", "stories", "apn")
ENRICH_COLUMNS = "radar_id, address, apn, status, prior_transfer_date, prior_price, pending_contract_date"


def now_iso():
    return datetime.utcnow().isoformat()


def payload_fields(payload):
    return {
        "address": payload.get("Address"),
        "city": payload.get("City"),
        "state": payload.get("State"),
        "zip": payload.get("ZipFive") or payload.get("Zip") or payload.get("ZIP"),
        "sqft": payload.get("SqFt"),
        "year_built": payload.get("YearBuilt"),
        "beds": payload.get("Beds"),
        "baths": payload.get("Baths"),
    }


def get_row(sb, radar_id, columns):
    data = sb.table("properties").select(columns).eq("radar_id", radar_id).execute().data
    return data[0] if data else None


def in_ledger(sb, table, radar_id):
    return bool(sb.table(table).select("radar_id").eq("radar_id", radar_id).execute().data)


def log_webhook_event(sb, endpoint, payload):
    """Best effort - a logging failure must never block a webhook."""
    try:
        sb.table("webhook_events").insert({
            "endpoint": endpoint,
            "radar_id": payload.get("RadarID") if isinstance(payload, dict) else None,
            "payload": payload,
        }).execute()
    except Exception as e:
        print(f"[webhook_events] could not log payload: {e}")


# ============================================================
# Sold list
# ============================================================

def process_radar_id(sb, pr, radar_id, payload, specs=None, extra=None):
    """Paid transactions pull (+ paid specs call unless `specs` is given),
    then upsert the sold record. Logic unchanged from the original main.py."""
    txns = pr.fetch_transactions(radar_id)
    top2 = pr.top_two_transfers(txns)
    if specs is None:
        specs = pr.fetch_property_specs(radar_id)

    record = {
        "radar_id": radar_id,
        **payload_fields(payload),
        "property_type": specs.get("property_type"),
        "pool": specs.get("pool"),
        "lot_sqft": specs.get("lot_sqft"),
        "garage": specs.get("garage"),
        "stories": specs.get("stories"),
        "apn": specs.get("apn") or (payload.get("APN") or "").strip() or None,
        "updated_at": now_iso(),
        **(extra or {}),
    }

    if not top2:
        record["status"] = "no_transfers_found"
        sb.table("properties").upsert(record).execute()
        return record

    latest = top2[0]
    prior = top2[1] if len(top2) > 1 else None

    record.update({
        "status": "complete" if prior else "partial_one_transfer",
        "latest_transfer_date": latest.get("RecDate"),
        "latest_price": latest.get("Amount"),
        "latest_seller": latest.get("Grantor"),
        "latest_buyer": latest.get("Grantee"),
    })

    if prior:
        record.update({
            "prior_transfer_date": prior.get("RecDate"),
            "prior_price": prior.get("Amount"),
            "prior_seller": prior.get("Grantor"),
            "prior_buyer": prior.get("Grantee"),
        })
        try:
            latest_amt = float(latest.get("Amount"))
            prior_amt = float(prior.get("Amount"))
            record["spread_amount"] = latest_amt - prior_amt
            if prior_amt:
                record["spread_pct"] = round((latest_amt - prior_amt) / prior_amt * 100, 2)
        except (TypeError, ValueError):
            pass
        try:
            d1 = datetime.strptime(latest.get("RecDate")[:10], "%Y-%m-%d")
            d2 = datetime.strptime(prior.get("RecDate")[:10], "%Y-%m-%d")
            record["days_held"] = (d1 - d2).days
        except (TypeError, ValueError, AttributeError):
            pass

    sb.table("properties").upsert(record).execute()
    return record


def handle_sold_webhook(sb, pr, payload):
    """
    Returns {"status": ..., "record": dict|None, "promoted": bool}.
    Raises on a processing error (caller returns HTTP 500 so PropertyRadar
    can retry; nothing is written to the ledger in that case).
    """
    radar_id = payload["RadarID"]
    row = get_row(sb, radar_id, "radar_id, status, source_list, " + ", ".join(SPEC_COLUMNS))
    promoting = bool(row and row.get("status") in PIPELINE_STATUSES)

    if not promoting and in_ledger(sb, "processed_radar_ids", radar_id):
        print(f"Skipping {radar_id} — already processed per ledger, no charge made.")
        return {"status": "skipped_already_processed", "record": None, "promoted": False}

    specs, extra = None, None
    if promoting:
        print(f"Promoting {row['status']} row {radar_id} to sold.")
        extra = {"sold_promoted_at": now_iso()}
        if row.get("apn") and row.get("property_type"):
            specs = {c: row.get(c) for c in SPEC_COLUMNS}   # skip the paid specs call
    else:
        # Write a pending row immediately so the event is never lost even if
        # the transaction-history pull below fails or times out. (Not done
        # when promoting: that row already exists and must keep its
        # under_contract status if this attempt fails.)
        inflight = {"radar_id": radar_id, "address": payload.get("Address"), "status": "pending"}
        if row is None:
            inflight["source_list"] = "sold"
        sb.table("properties").upsert(inflight).execute()

    try:
        record = process_radar_id(sb, pr, radar_id, payload, specs=specs, extra=extra)
    except Exception:
        if not promoting:
            sb.table("properties").upsert({"radar_id": radar_id, "status": "error"}).execute()
        # Deliberately NOT written to processed_radar_ids so a resend retries.
        raise

    sb.table("processed_radar_ids").upsert({
        "radar_id": radar_id,
        "last_status": record.get("status"),
    }).execute()
    return {"status": record.get("status"), "record": record, "promoted": promoting}


# ============================================================
# Active and pending lists
# ============================================================

def handle_pipeline_webhook(sb, pr, payload, stage):
    """
    New match on the ACTIVE (stage="active") or PENDING (stage="pending")
    list. For a property we don't have yet, paid calls: transactions (to get
    the flipper's purchase = most recent recorded transfer) + specs (type,
    APN, pool, lot, garage, stories). MLS details are filled in afterwards by
    enrich_pending (free).

    Returns {"status": ..., "record": dict|None}. `record` is set when the
    caller should run enrich_pending on it. Raises on processing error.
    """
    if stage not in INITIAL_STATUS:
        raise ValueError(f"unknown stage {stage!r}")
    radar_id = payload["RadarID"]
    row = get_row(sb, radar_id, ENRICH_COLUMNS + ", source_list")

    if row:
        if row.get("source_list") not in PIPELINE_SOURCES:
            # Already in our sold data (an earlier flip of this house, or
            # the sold list beat this list). Never overwrite it.
            print(f"Skipping {stage} {radar_id} — already in sold data ({row.get('status')}), no charge made.")
            return {"status": "skipped_already_in_sold_data", "record": None}

        status = row.get("status")
        if stage == "pending" and status in ("listed", "delisted", "fell_through"):
            # The listed flip went under contract: same row, no paid call.
            now = now_iso()
            sb.table("properties").update({
                "status": "under_contract",
                "stage_changed_at": now,
                "fell_through_at": None,
            }).eq("radar_id", radar_id).execute()
            print(f"{radar_id}: {status} -> under_contract (pending list), no charge made.")
            return {"status": "promoted_to_under_contract",
                    "record": {**row, "status": "under_contract"}}

        if status in PIPELINE_STATUSES or status == "complete":
            return {"status": "skipped_already_tracked", "record": None}
        # else: an earlier attempt failed (error / in-flight) -> retry below,
        # unless it was already paid for (ledger check next)

    if in_ledger(sb, "processed_pending_radar_ids", radar_id):
        print(f"Skipping {stage} {radar_id} — already processed per pipeline ledger, no charge made.")
        return {"status": "skipped_already_processed", "record": None}

    now = now_iso()
    sb.table("properties").upsert({
        "radar_id": radar_id,
        "address": payload.get("Address"),
        "status": "pending",
        "source_list": stage,
        "pending_detected_at": now,
        "stage_changed_at": now,
    }).execute()

    try:
        txns = pr.fetch_transactions(radar_id)
        transfers = pr.top_two_transfers(txns)
        specs = pr.fetch_property_specs(radar_id)
    except Exception:
        sb.table("properties").upsert({"radar_id": radar_id, "status": "error"}).execute()
        raise

    record = {
        "radar_id": radar_id,
        **payload_fields(payload),
        "property_type": specs.get("property_type"),
        "pool": specs.get("pool"),
        "lot_sqft": specs.get("lot_sqft"),
        "garage": specs.get("garage"),
        "stories": specs.get("stories"),
        "apn": specs.get("apn") or (payload.get("APN") or "").strip() or None,
        "source_list": stage,
        "updated_at": now_iso(),
    }

    if not transfers:
        record["status"] = "no_transfers_found"
    else:
        purchase = transfers[0]   # flipper's purchase: the resale hasn't recorded yet
        record.update({
            "status": INITIAL_STATUS[stage],
            "prior_transfer_date": purchase.get("RecDate"),
            "prior_price": purchase.get("Amount"),
            "prior_seller": purchase.get("Grantor"),
            "prior_buyer": purchase.get("Grantee"),
        })

    sb.table("properties").upsert(record).execute()
    sb.table("processed_pending_radar_ids").upsert({
        "radar_id": radar_id,
        "last_status": record["status"],
    }).execute()
    return {"status": record["status"],
            "record": record if record["status"] in PIPELINE_STATUSES else None}


def handle_pending_webhook(sb, pr, payload):
    return handle_pipeline_webhook(sb, pr, payload, "pending")


def handle_active_webhook(sb, pr, payload):
    return handle_pipeline_webhook(sb, pr, payload, "active")


# ============================================================
# Daily MLS re-check of pending rows (free - Realtyfeed only)
# ============================================================

RECHECK_COLUMNS = ENRICH_COLUMNS


def _fetch_all(build_query, page=1000):
    rows, start = [], 0
    while True:
        batch = build_query().order("radar_id").range(start, start + page - 1).execute().data or []
        rows.extend(batch)
        if len(batch) < page:
            return rows
        start += page


def rows_to_recheck(sb):
    """listed + under_contract always; fell_through / delisted for
    RECHECK_ENDED_DAYS after they ended (they may come back on market)."""
    ended_cutoff = (datetime.utcnow() - timedelta(days=RECHECK_ENDED_DAYS)).isoformat()
    live = _fetch_all(lambda: sb.table("properties").select(RECHECK_COLUMNS)
                      .in_("status", ["listed", "under_contract"]))
    ended = _fetch_all(lambda: sb.table("properties").select(RECHECK_COLUMNS)
                       .in_("status", ["fell_through", "delisted"]).gte("stage_changed_at", ended_cutoff))
    return live + ended


def recheck_pending(sb, mls_client):
    if not mls_client.configured:
        print("[pipeline] Realtyfeed not configured - skipping MLS re-check")
        return {}
    tally = {}
    for row in rows_to_recheck(sb):
        try:
            result = enrich_pending(sb, mls_client, row)
            key = f"{result.get('status', row['status'])}/{result.get('pending_mls_status')}"
        except Exception as e:
            print(f"[pipeline] ERROR re-checking {row['radar_id']}: {e}")
            key = "error"
        tally[key] = tally.get(key, 0) + 1
    print(f"[pipeline] re-check done: {tally}")
    return tally


# ============================================================
# Retention
# ============================================================

def pipeline_rows_to_prune(sb, now=None):
    """radar_ids of not-yet-sold rows past their stage's retention (see
    RETENTION in the module docstring). Pure logic over one read."""
    now = now or datetime.utcnow()
    cutoff = (now - timedelta(days=STAGE_RETENTION_DAYS)).date()
    rows = _fetch_all(lambda: sb.table("properties")
                      .select("radar_id, status, created_at, stage_changed_at, pending_contract_date, pending_mls_status")
                      .in_("source_list", list(PIPELINE_SOURCES)))
    out = []
    for r in rows:
        status = r.get("status")
        entered = parse_date(r.get("stage_changed_at")) or parse_date(r.get("created_at"))
        if status == "under_contract":
            clock = parse_date(r.get("pending_contract_date")) or entered
        elif status == "listed":
            # Kept while the MLS confirms the listing is live
            clock = None if r.get("pending_mls_status") == "active" else entered
        elif status == "delisted":
            clock = entered
        elif status in FAILED_STATUSES:
            clock = parse_date(r.get("created_at"))
        else:
            clock = None   # complete, fell_through -> normal 18-month rule
        if clock and clock < cutoff:
            out.append(r["radar_id"])
    return out


def prune_old_properties(sb):
    """
    - Sold data: latest_transfer_date older than 18 months, or no transfer
      date and the row untouched for 18 months (unchanged).
    - Not-yet-sold rows: per-stage 60-day rules (module docstring).
    - webhook_events older than 90 days.
    Never touches either ledger table - they are permanent by design.
    """
    now = datetime.utcnow()
    cutoff = (now - timedelta(days=RETENTION_MONTHS * 30)).date().isoformat()
    events_cutoff = (now - timedelta(days=WEBHOOK_EVENT_RETENTION_DAYS)).isoformat()
    counts = {}

    try:
        counts["sold_with_date"] = len(
            sb.table("properties").delete().lt("latest_transfer_date", cutoff).execute().data or [])
        counts["no_date"] = len(
            sb.table("properties").delete().is_("latest_transfer_date", "null").lt("updated_at", cutoff).execute().data or [])
        stale = pipeline_rows_to_prune(sb, now)
        deleted = 0
        for i in range(0, len(stale), 200):
            deleted += len(sb.table("properties").delete().in_("radar_id", stale[i:i + 200]).execute().data or [])
        counts["pipeline_expired"] = deleted
    except Exception as e:
        print(f"[prune] ERROR during pruning: {e}")

    try:
        counts["webhook_events"] = len(
            sb.table("webhook_events").delete().lt("received_at", events_cutoff).execute().data or [])
    except Exception as e:
        print(f"[prune] ERROR pruning webhook_events: {e}")

    if any(counts.values()):
        print(f"[prune] Deleted: {counts}")
    return counts
