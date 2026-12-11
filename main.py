"""
PropertyRadar -> Railway -> Supabase pipeline
------------------------------------------------
Receives a webhook from PropertyRadar every time a new property matches a
monitored Dynamic List, fetches that property's ownership-transfer history
(same filtering logic validated in propertyradar_transaction_pull.py), and
upserts the result into a Supabase Postgres table. Also serves a token-
protected CSV export of the whole table.

RETENTION: rows in `properties` older than 18 months (based on
latest_transfer_date, or updated_at for rows with no transfer date) are
automatically deleted by a daily background job. Pending-list rows that
never sell are deleted after 60 days. This keeps the analytical
table lean and relevant. The webhook's cost-safeguard does NOT depend on
`properties` for this reason — see processed_radar_ids below.

ENDPOINTS
  POST /webhook/propertyradar           <- SOLD list "New Match" payloads
  POST /webhook/propertyradar/pending   <- PENDING list "New Match" payloads
  POST /webhook/propertyradar/active    <- ACTIVE (listed) list "New Match" payloads
  GET  /export.csv?token=...            <- streams the current table as a CSV
  GET  /admin/recheck-pending?token=... <- runs the pending MLS re-check now (free)
  GET  /health                          <- for Railway's health check

ACTIVE + PENDING FLIPS: see flows.py for how not-yet-sold rows move
listed -> under_contract -> sold, are re-checked daily against the MLS, and
are pruned.

ENVIRONMENT VARIABLES (set these in Railway's dashboard, not in code)
  PROPERTYRADAR_API_KEY      your PropertyRadar API key (same one used locally)
  PROPERTYRADAR_WEBHOOK_SECRET   the Webhook Secret you set in PropertyRadar's
                              Add Integration dialog (Account Settings ->
                              Integrations & API)
  SUPABASE_URL                from Supabase project settings -> API
  SUPABASE_SERVICE_KEY        the SERVICE ROLE key (not the anon key — this
                              service needs write access), from the same page
  EXPORT_TOKEN                 a password you make up, required as
                              ?token=... on /export.csv and /admin/*
  PROPERTYRADAR_PENDING_WEBHOOK_SECRET  OPTIONAL. Secret for the active and
                              pending lists' webhooks if you gave them a
                              different one; PROPERTYRADAR_WEBHOOK_SECRET is
                              always accepted too.
  REALTYFEED_CLIENT_ID        MLS (Realtyfeed) client_id - see mls.py
  REALTYFEED_CLIENT_SECRET    MLS (Realtyfeed) client_secret
  REALTYFEED_API_KEY          OPTIONAL, only if your account needs x-api-key

MLS ENRICHMENT (Phase 2):
  After a new property is processed and recorded in the ledger, its APN is
  looked up in the MLS in a background task (so PropertyRadar's webhook
  gets its 200 immediately). An MLS failure can never cause a PropertyRadar
  re-charge: the ledger is written BEFORE the MLS step runs. Logic lives in
  mls.py and is shared with phase1_backfill.py.

NOTE ON THE WEBHOOK SECRET HEADER:
  Confirmed against a real PropertyRadar webhook delivery: they send the
  Webhook Secret as a standard "Authorization: Bearer <secret>" header.
  This is what the code below checks.

NOTE ON processed_radar_ids:
  This is a small, PERMANENT table (never pruned) that exists purely to
  remember "we already paid PropertyRadar for this RadarID at least once."
  It's checked BEFORE the paid transactions call, and is separate from
  `properties` specifically so that pruning old analytical data can never
  cause a RadarID to look "new" again and get double-charged.
"""

import csv
import hashlib
import hmac
import io
import json
import os
import threading
import time

from fastapi import FastAPI, Request, HTTPException, Query, BackgroundTasks
from fastapi.responses import StreamingResponse
from supabase import create_client, Client

import propertyradar as pr
from flows import (
    handle_sold_webhook, handle_pipeline_webhook, log_webhook_event,
    recheck_pending, prune_old_properties,
)
from mls import RealtyfeedClient, enrich_property, enrich_pending

app = FastAPI()

# ============================================================
# Config (from environment — never hardcode secrets here)
# ============================================================
WEBHOOK_SECRET = os.environ.get("PROPERTYRADAR_WEBHOOK_SECRET", "")
PENDING_WEBHOOK_SECRET = os.environ.get("PROPERTYRADAR_PENDING_WEBHOOK_SECRET", "")
EXPORT_TOKEN = os.environ.get("EXPORT_TOKEN", "")
SUPABASE_URL = os.environ.get("SUPABASE_URL", "")
SUPABASE_SERVICE_KEY = os.environ.get("SUPABASE_SERVICE_KEY", "")

supabase: Client = create_client(SUPABASE_URL, SUPABASE_SERVICE_KEY) if SUPABASE_URL else None
mls_client = RealtyfeedClient()  # reads REALTYFEED_* env vars; no-op if unset


def clean_secret(s):
    """Ignore stray whitespace and wrapping quotes, the usual copy/paste and
    env-variable-editor artifacts."""
    return (s or "").strip().strip('"').strip("'").strip()


def bearer_token(header):
    h = (header or "").strip()
    if h.lower().startswith("bearer "):
        h = h[7:]
    return clean_secret(h)


def fingerprint(s):
    return hashlib.sha256(s.encode()).hexdigest()[:8] if s else "-"


async def read_webhook(request: Request, secrets, endpoint):
    body = await request.body()
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        raise HTTPException(status_code=400, detail="Invalid JSON payload")

    # Confirmed against a real PropertyRadar webhook: they send the secret
    # as a standard "Authorization: Bearer <secret>" header.
    expected = []
    for s in secrets:
        c = clean_secret(s)
        if c and c not in expected:
            expected.append(c)
    if expected:
        got = bearer_token(request.headers.get("authorization", ""))
        if not any(hmac.compare_digest(got.encode(), e.encode()) for e in expected):
            # Safe to log: lengths and a short hash fingerprint, never the secret.
            print(f"[auth] {endpoint} webhook rejected: received len={len(got)} fp={fingerprint(got)}; "
                  f"expected " + " or ".join(f"len={len(e)} fp={fingerprint(e)}" for e in expected))
            raise HTTPException(status_code=401, detail="Webhook secret did not match")

    if not isinstance(payload, dict) or not payload.get("RadarID"):
        log_webhook_event(supabase, endpoint, payload)
        raise HTTPException(status_code=400, detail="No RadarID in payload")

    log_webhook_event(supabase, endpoint, payload)
    return payload


# ============================================================
# Routes
# ============================================================

@app.post("/webhook/propertyradar")
async def propertyradar_webhook(request: Request, background_tasks: BackgroundTasks):
    """SOLD list. Also promotes an existing pending row for the same RadarID."""
    payload = await read_webhook(request, [WEBHOOK_SECRET], "sold")
    try:
        result = handle_sold_webhook(supabase, pr, payload)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    # Phase 2: MLS enrichment, AFTER the ledger write so an MLS problem can
    # never make this RadarID look unpaid. Runs in the background so the
    # webhook responds immediately.
    if result["record"] and mls_client.configured:
        background_tasks.add_task(run_mls_enrichment, result["record"])

    return {"ok": True, "radar_id": payload["RadarID"], "status": result["status"],
            "promoted_from_pending": result.get("promoted", False)}


async def pipeline_webhook(request: Request, background_tasks: BackgroundTasks, stage):
    payload = await read_webhook(request, [PENDING_WEBHOOK_SECRET, WEBHOOK_SECRET], stage)
    try:
        result = handle_pipeline_webhook(supabase, pr, payload, stage)
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

    if result["record"] and mls_client.configured:
        background_tasks.add_task(run_pending_enrichment, result["record"])

    return {"ok": True, "radar_id": payload["RadarID"], "status": result["status"]}


@app.post("/webhook/propertyradar/pending")
async def propertyradar_pending_webhook(request: Request, background_tasks: BackgroundTasks):
    """PENDING list. New property -> under_contract. Already-tracked listed /
    delisted / fell-through property -> moved to under_contract, no charge."""
    return await pipeline_webhook(request, background_tasks, "pending")


@app.post("/webhook/propertyradar/active")
async def propertyradar_active_webhook(request: Request, background_tasks: BackgroundTasks):
    """ACTIVE (listed) list. New property -> listed."""
    return await pipeline_webhook(request, background_tasks, "active")


def run_mls_enrichment(record):
    try:
        summary = enrich_property(supabase, mls_client, record)
        print(f"[mls] {record['radar_id']}: {summary.get('mls_status')} "
              f"DOM={summary.get('days_on_market')} L/S={summary.get('list_to_sold_ratio')}")
    except Exception as e:
        # Never crash the service over enrichment; the row just keeps
        # mls_status null and can be picked up by `phase1_backfill.py mls`.
        print(f"[mls] ERROR enriching {record.get('radar_id')}: {e}")


def run_pending_enrichment(record):
    try:
        result = enrich_pending(supabase, mls_client, record)
        print(f"[pipeline] {record['radar_id']}: {result.get('status', record.get('status'))} / MLS {result.get('pending_mls_status')} "
              f"contract={result.get('pending_contract_date')} list={result.get('pending_list_price')} "
              f"days_to_contract={result.get('pending_days_to_contract')}")
    except Exception as e:
        # The daily re-check will pick it up again.
        print(f"[pipeline] ERROR enriching {record.get('radar_id')}: {e}")


def require_token(token):
    if not EXPORT_TOKEN or token != EXPORT_TOKEN:
        raise HTTPException(status_code=401, detail="Invalid or missing token")


@app.get("/admin/recheck-pending")
def admin_recheck_pending(background_tasks: BackgroundTasks, token: str = Query(...)):
    """Runs the (free) MLS re-check of listed / under-contract rows now
    instead of waiting for the daily run. Results go to the Railway logs."""
    require_token(token)
    background_tasks.add_task(recheck_pending, supabase, mls_client)
    return {"ok": True, "started": "pending re-check (see Railway logs)"}


@app.get("/export.csv")
def export_csv(token: str = Query(...)):
    require_token(token)

    # Supabase returns at most 1000 rows per request, so page through
    # everything (the table is already past 1000 rows).
    data, start, page = [], 0, 1000
    while True:
        batch = supabase.table("properties").select("*").order("radar_id").range(start, start + page - 1).execute().data or []
        data.extend(batch)
        if len(batch) < page:
            break
        start += page

    output = io.StringIO()
    if data:
        writer = csv.DictWriter(output, fieldnames=list(data[0].keys()))
        writer.writeheader()
        writer.writerows(data)
    output.seek(0)

    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=propertyradar_export.csv"},
    )


@app.get("/health")
def health():
    return {"status": "ok"}


# ============================================================
# Daily jobs: retention + pending MLS re-check
# ============================================================

def _daily_loop():
    # Run once shortly after startup, then once every 24 hours. This is a
    # plain in-process scheduler (no external cron dependency, no
    # assumptions about Supabase plan tier) — reliable as long as the
    # Railway service itself is running, which it always is.
    time.sleep(60)  # brief delay so startup isn't slowed down
    while True:
        prune_old_properties(supabase)
        try:
            recheck_pending(supabase, mls_client)
        except Exception as e:
            print(f"[pipeline] ERROR in daily re-check: {e}")
        time.sleep(24 * 60 * 60)


if supabase:
    threading.Thread(target=_daily_loop, daemon=True).start()