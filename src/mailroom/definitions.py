"""Definitions: add the IGDB enrichment assets (igdb_matches, game_metadata,
catalog_views) alongside the existing chains."""

from __future__ import annotations

import os

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
    resource,
)

from mailroom.clients import igdb_resource, msgvault_resource, psn_api_resource


@resource
def db_url_resource(context) -> str:  # type: ignore[no-untyped-def]
    """The store location as a Dagster RESOURCE (not a plain string).

    Dagster only injects @resource-wrapped entries into asset contexts; a
    plain-value `Definitions(resources={"db_url": "sqlite:///..."})` entry is
    not attached, which made every materialization fail with
    `Unknown resource db_url` (memos/mailroom-deploy-bugs BUG-1).
    """
    return os.environ.get("MAILROOM_DB_URL", "sqlite:////data/mailroom.db")
from mailroom.verticals.game_catalog.assets import (
    backfill_missing_receipts,
    backfill_psn_receipts,
    backfill_retailer_receipts,
    catalog_games,
    catalog_quality_repairs,
    catalog_views,
    classified_game_items,
    dedupe_owned_games,
    essentials_claim_dates,
    essentials_feed,
    essentials_lineup,
    game_covers,
    game_metadata,
    igdb_matches,
    owned_games,
    parsed_purchases_digital,
    parsed_purchases_physical,
    psn_api_owned,
    psn_playtime,
    purchase_date_backfill,
    raw_psn_receipts,
    raw_retailer_receipts,
    record_known_order_items,
)

# Catalog daily — email receipts -> owned_games -> incremental IGDB enrichment.
# New purchases are matched, deduped, enriched and in the views within 24h.
# igdb_matches runs WITHOUT recheck here (only rows with igdb_id IS NULL hit the
# IGDB API), so a daily tick is cheap; game_metadata is paced + resumable.
catalog_daily_job = define_asset_job(
    "catalog_daily",
    selection=AssetSelection.keys(
        "raw_psn_receipts",
        "raw_retailer_receipts",
        "parsed_purchases_digital",
        "parsed_purchases_physical",
        "classified_game_items",
        "owned_games",
        "purchase_date_backfill",
        "igdb_matches",
        "dedupe_owned_games",
        "catalog_quality_repairs",
        "game_metadata",
        "catalog_games",
        "game_covers",
        "catalog_views",
    ),
)
catalog_daily_schedule = ScheduleDefinition(
    job=catalog_daily_job,
    cron_schedule="0 6 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

# PSN full-library sync — every Tuesday 21:00 local (Essentials drop is the
# first Tuesday; weekly catches late claims + mid-month Extra/Premium adds).
# Re-scrapes the Essentials monthly list first (essentials_feed) so a newly
# claimed monthly is dated the same night, then runs the incremental
# enrichment tail. Degrades to credentials.status=needs_refresh on auth
# failure and catches up on the next valid token
# (memos/game-catalog-pipeline §PSN sync).
psn_sync_job = define_asset_job(
    "psn_sync",
    selection=AssetSelection.keys(
        "psn_api_owned",
        "psn_playtime",
        "essentials_feed",
        "essentials_claim_dates",
        "igdb_matches",
        "dedupe_owned_games",
        "game_metadata",
        "catalog_games",
        "game_covers",
        "catalog_views",
    ),
)
psn_sync_schedule = ScheduleDefinition(
    job=psn_sync_job,
    cron_schedule="0 21 * * 2",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Catalog recheck — re-match EVERY owned row with the exact-name/platform
# matcher + refresh metadata + views (heals wrong IGDB picks like Elden Ring
# -> Nightreign). catalog_quality_repairs runs after the re-match to split
# jammed rows / retire junk that the matcher can't undo. Trigger from the UI
# (Jobs tab -> Launch) or via the igdb_matches asset's config (Materialize
# with config {"recheck": true}).
catalog_recheck_job = define_asset_job(
    "catalog_recheck",
    selection=AssetSelection.keys(
        "igdb_matches",
        "dedupe_owned_games",
        "catalog_quality_repairs",
        "game_metadata",
        "catalog_games",
        "game_covers",
        "catalog_views",
    ),
    config={"ops": {"igdb_matches": {"config": {"recheck": True}}}},
)

# PS+ Essential acquisition-date backfill — seeds the curated essentials_lineup
# lookup, scrapes the authoritative monthly list for months the seed lacks, and
# writes acquisition_date = available_from (first Tuesday of the offer month)
# onto digital psplus_claimed rows that lack one. Rebuilds the read model so
# pshelf reflects the dates. Manual/one-time (memos/
# psplus-essentials-acquisition-date-backfill). Idempotent — safe to re-run.
essentials_backfill_job = define_asset_job(
    "essentials_backfill",
    selection=AssetSelection.keys(
        "essentials_lineup",
        "essentials_feed",
        "essentials_claim_dates",
        "catalog_games",
        "catalog_views",
    ),
)

# Essentials ongoing upkeep — scrape the authoritative monthly list for any new
# months/rows and date newly-claimed Essential monthlies, then rebuild the
# pshelf read model (catalog_games/catalog_views) in the same run so the date is
# visible immediately. Runs daily (lineups update when Sony announces the next
# month). Idempotent.
essentials_auto_job = define_asset_job(
    "essentials_auto",
    selection=AssetSelection.keys(
        "essentials_feed",
        "essentials_claim_dates",
        "catalog_games",
        "catalog_views",
    ),
)

# Metadata refresh — re-fetch cached IGDB payloads so ratings don't freeze at
# the value they had when a game was first matched, and so a title matched
# before IGDB rated it (a launch-day purchase like GTA V) picks its score up
# later. Monthly is plenty: IGDB total_rating moves slowly, and the sweep costs
# one details call per affected game (`refresh_stale_days` = 90) plus one per
# still-unrated game. Manual launch doubles as the one-off "fill in the blanks"
# backfill.
metadata_refresh_job = define_asset_job(
    "metadata_refresh",
    selection=AssetSelection.keys("game_metadata"),
    config={
        "ops": {
            "game_metadata": {
                "config": {"refresh_missing_ratings": True, "refresh_stale_days": 90}
            }
        }
    },
)
metadata_refresh_schedule = ScheduleDefinition(
    job=metadata_refresh_job,
    cron_schedule="0 7 1 * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

# Purchase-date backfill — date purchased games that lack one from their
# receipt/email (physical + psn_api-only digitals matched to PSN receipts).
# Also self-heals in catalog_daily. Manual/one-time; idempotent.
purchase_dates_backfill_job = define_asset_job(
    "purchase_dates_backfill",
    selection=AssetSelection.keys("purchase_date_backfill"),
)

# Full receipt sweep — pull every PSN + retailer (incl. Gameflip digital keys)
# receipt out of msgvault that the incremental assets never captured (their
# first runs only kept the most recent receipts). Run this, then catalog_daily
# to parse, classify, dedupe and date the newly-captured purchases. Idempotent.
receipts_full_backfill_job = define_asset_job(
    "receipts_full_backfill",
    selection=AssetSelection.keys("backfill_psn_receipts", "backfill_retailer_receipts"),
)
essentials_auto_schedule = ScheduleDefinition(
    job=essentials_auto_job,
    cron_schedule="30 8 * * *",
    execution_timezone="America/New_York",
    default_status=DefaultScheduleStatus.RUNNING,
)

definitions = Definitions(
    assets=[
        raw_psn_receipts,
        backfill_psn_receipts,
        backfill_retailer_receipts,
        parsed_purchases_digital,
        raw_retailer_receipts,
        backfill_missing_receipts,
        record_known_order_items,
        parsed_purchases_physical,
        classified_game_items,
        owned_games,
        psn_api_owned,
        psn_playtime,
        essentials_lineup,
        essentials_claim_dates,
        essentials_feed,
        purchase_date_backfill,
        igdb_matches,
        dedupe_owned_games,
        catalog_quality_repairs,
        game_metadata,
        catalog_games,
        game_covers,
        catalog_views,
    ],
    resources={
        "msgvault": msgvault_resource,
        "igdb": igdb_resource,
        "psn_api": psn_api_resource,
        "db_url": db_url_resource,
    },
    jobs=[catalog_recheck_job, essentials_backfill_job, essentials_auto_job, metadata_refresh_job, purchase_dates_backfill_job, receipts_full_backfill_job],
    schedules=[catalog_daily_schedule, psn_sync_schedule, essentials_auto_schedule, metadata_refresh_schedule],
)
