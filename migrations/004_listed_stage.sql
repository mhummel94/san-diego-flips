-- ============================================================
-- Migration 004: listed (active) stage + stage-based retention
-- Run once in the Supabase SQL Editor, BEFORE deploying the matching code.
-- Safe to re-run: every statement is idempotent.
--
-- Not-yet-sold flips now move through these statuses (see flows.py):
--
--     listed  ->  under_contract  ->  complete (sold)
--        |              |
--     delisted      fell_through
--
--   listed          on the market, no accepted offer (ACTIVE list)
--   under_contract  pending / active-under-contract (PENDING list)
--   fell_through    was under contract, escrow failed
--   delisted        listing canceled / expired / withdrawn with no contract
--
-- source_list now also takes 'active' (row first came from the active list).
-- ============================================================

-- When the row entered its current status. Drives the 60-day retention
-- clock and the re-check window for ended listings.
alter table properties add column if not exists stage_changed_at timestamptz;

update properties
   set stage_changed_at = coalesce(fell_through_at, pending_detected_at, created_at)
 where source_list in ('pending', 'active')
   and stage_changed_at is null;

-- ------------------------------------------------------------
-- One-time cleanup of the first export (Dec 11, 2026). It came from a list
-- that mixed active and pending flips, and before the 'listed' status
-- existed, so listings the MLS shows as plain Active were saved as
-- under_contract. Move them to the stage the MLS shows.
-- ------------------------------------------------------------
update properties
   set status = 'listed', source_list = 'active'
 where source_list = 'pending'
   and status = 'under_contract'
   and pending_mls_status = 'active'
   and pending_contract_date is null;

-- Listings that ended without ever going under contract were marked
-- fell_through; they're delisted.
update properties
   set status = 'delisted', fell_through_at = null
 where source_list = 'pending'
   and status = 'fell_through'
   and pending_contract_date is null;
