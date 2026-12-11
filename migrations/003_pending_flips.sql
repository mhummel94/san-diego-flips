-- ============================================================
-- Migration 003: pending (under-contract) flips
-- Run once in the Supabase SQL Editor (flip-tracking project).
-- Safe to re-run: every statement is idempotent.
--
-- HOW PENDING FLIPS ARE STORED
--   A pending flip lives in the same `properties` row it will have once it
--   sells (same radar_id), so the sold webhook can promote it in place.
--
--   status values added by this migration:
--     under_contract  flipper's resale is pending / active-under-contract
--     fell_through    the pending deal fell out of escrow (back on market,
--                     canceled, expired or withdrawn)
--   When the sold list later matches the property, the row becomes
--   status = 'complete' like every other sold flip; the pending_* columns
--   are kept so pending vs. final numbers can be compared.
--
--   For a pending row the flipper's PURCHASE goes in prior_* (exactly where
--   it ends up after the sale) and latest_* stays empty until the resale
--   records. Reports that filter status = 'complete' are unaffected.
-- ============================================================

-- ------------------------------------------------------------
-- 1. Which PropertyRadar list first brought the row in
-- ------------------------------------------------------------
alter table properties add column if not exists source_list text;   -- 'sold' | 'pending'
update properties set source_list = 'sold' where source_list is null;
create index if not exists idx_properties_source_list on properties (source_list);

-- ------------------------------------------------------------
-- 2. Pending-stage columns (from the MLS, captured while under contract)
-- ------------------------------------------------------------
alter table properties add column if not exists pending_detected_at timestamptz;     -- when the pending webhook created the row
alter table properties add column if not exists pending_mls_status text;             -- pending | active | closed | off_market | not_found | no_listing_after_purchase | no_apn | error
alter table properties add column if not exists pending_listing_keys text[];
alter table properties add column if not exists pending_listing_count integer;       -- 1 = no relist before going pending
alter table properties add column if not exists pending_first_on_market date;
alter table properties add column if not exists pending_contract_date date;
alter table properties add column if not exists pending_days_to_contract integer;    -- active days, first on market -> contract (relist gaps excluded)
alter table properties add column if not exists pending_list_price numeric;          -- current list price on the pending listing
alter table properties add column if not exists pending_highest_list_price numeric;  -- max OriginalListPrice across the merged chain
alter table properties add column if not exists projected_spread_amount numeric;     -- pending_list_price - prior_price (purchase); NOT a sale price
alter table properties add column if not exists projected_spread_pct numeric;
alter table properties add column if not exists pending_close_date date;             -- set if the MLS shows it closed before the sold list catches it
alter table properties add column if not exists pending_close_price numeric;
alter table properties add column if not exists pending_checked_at timestamptz;      -- last MLS re-check (runs daily)
alter table properties add column if not exists fell_through_at timestamptz;
alter table properties add column if not exists sold_promoted_at timestamptz;        -- when the sold webhook turned this pending row into a sale

create index if not exists idx_properties_pending_contract on properties (pending_contract_date);

-- ------------------------------------------------------------
-- 3. Permanent "already paid" ledger for the PENDING stage
-- ------------------------------------------------------------
-- Same idea as processed_radar_ids (which stays the SOLD-stage ledger):
-- never pruned, checked before any paid PropertyRadar call. Separate
-- tables mean a property can be paid for once as pending and once as
-- sold, but never twice for the same stage.
create table if not exists processed_pending_radar_ids (
    radar_id text primary key,
    last_status text,
    created_at timestamptz default now()
);

-- ------------------------------------------------------------
-- 4. Raw webhook payloads (debugging; pruned after 90 days)
-- ------------------------------------------------------------
-- Lets us see exactly which fields PropertyRadar sends for each list.
-- Headers are NOT stored (they contain the webhook secret).
create table if not exists webhook_events (
    id bigserial primary key,
    received_at timestamptz default now(),
    endpoint text,
    radar_id text,
    payload jsonb
);
create index if not exists idx_webhook_events_received on webhook_events (received_at);

-- ------------------------------------------------------------
-- 5. Read access for the MCP server's read-only role
-- ------------------------------------------------------------
-- New columns on `properties` are covered by its existing table-level grant.
alter table processed_pending_radar_ids enable row level security;
alter table webhook_events enable row level security;

do $$
begin
    if exists (select 1 from pg_roles where rolname = 'flip_readonly') then
        execute 'grant select on webhook_events to flip_readonly';
        if not exists (select 1 from pg_policies where tablename = 'webhook_events'
                       and policyname = 'flip_readonly_select') then
            execute 'create policy flip_readonly_select on webhook_events for select to flip_readonly using (true)';
        end if;
    end if;
end $$;
