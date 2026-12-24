"""
Rebuild landing_page_daily and landing_page_hourly for a date window from the data already in the brand DB
(shopify_orders + returns_fact + the products pipeline's session tables). No Shopify calls.

  * Dry-run by default: prints, per brand, how many dates it would rebuild.
  * --apply: creates the two tables if missing (CREATE TABLE IF NOT EXISTS, same DDL as the live pipeline) and
    rebuilds them in chunks of dates.

Orders only carry a landing path where Shopify's landing_site / the full_url note attribute was stored; run
backfill_landing_page_path.py (full_url) and the normal orders backfill (landing_site) first to widen coverage.

Usage (from the repo root):
  python "backfill scripts/backfill_landing_page_tables.py" --start 2026-09-01T00:00:00 --end 2026-12-24T23:59:59 [--brand-index N] [--apply]
"""

import argparse
import logging
import os
import sys
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if PROJECT_ROOT not in sys.path:
    sys.path.append(PROJECT_ROOT)

try:
    import aws_background
except ImportError:
    import traceback

    traceback.print_exc()
    print("Error: Could not import aws_background.py. Run this script from the repo environment.")
    sys.exit(1)

from pipeline.landing_page import (
    update_landing_page_daily_incremental,
    update_landing_page_hourly_incremental,
)
from pipeline.schema_migrations import ensure_summary_tables

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [LANDING-PAGE-BACKFILL] %(levelname)s %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

IST = ZoneInfo("Asia/Kolkata")
CHUNK_DAYS = 7


def _parse_ist_dt(value: str) -> datetime:
    dt = datetime.fromisoformat(value)
    if dt.tzinfo is None:
        return dt.replace(tzinfo=IST)
    return dt.astimezone(IST)


def _dates_between(start_dt: datetime, end_dt: datetime):
    current = start_dt.date()
    last = end_dt.date()
    while current <= last:
        yield current.strftime("%Y-%m-%d")
        current += timedelta(days=1)


def backfill_brand(brand_index: int, dates, apply: bool):
    brand_name = os.environ.get(f"BRAND_NAME_{brand_index}", f"Brand_{brand_index}")
    if not apply:
        logger.info(f"[{brand_name}] DRY-RUN: would rebuild landing_page_daily + landing_page_hourly for {len(dates)} date(s)")
        return

    with aws_background.get_db_cursor(brand_index, dictionary=False) as (cursor, connection):
        ensure_summary_tables(cursor, connection)  # CREATE TABLE IF NOT EXISTS for both tables
        for i in range(0, len(dates), CHUNK_DAYS):
            chunk = dates[i : i + CHUNK_DAYS]
            update_landing_page_daily_incremental(cursor, connection, brand_name, chunk)
            update_landing_page_hourly_incremental(cursor, connection, brand_name, chunk)
            logger.info(f"[{brand_name}] rebuilt {chunk[0]}..{chunk[-1]}")
    logger.info(f"[{brand_name}] APPLIED: rebuilt {len(dates)} date(s)")


def main():
    parser = argparse.ArgumentParser(description="Rebuild landing_page_daily / landing_page_hourly from existing data")
    parser.add_argument("--start", type=str, help="Start datetime in IST (YYYY-MM-DDTHH:mm:ss). Defaults to BACKFILL_START_IST.")
    parser.add_argument("--end", type=str, help="End datetime in IST (YYYY-MM-DDTHH:mm:ss). Defaults to BACKFILL_END_IST.")
    parser.add_argument("--brand-index", type=int, help="Specific brand index. Defaults to BACKFILL_BRAND_INDICES or all active brands.")
    parser.add_argument("--apply", action="store_true", help="Write the tables. Without it the script only reports (dry-run).")
    args = parser.parse_args()

    aws_background.initialize_brand_configs()

    start_dt = _parse_ist_dt(args.start) if args.start else aws_background.BACKFILL_START_IST
    end_dt = _parse_ist_dt(args.end) if args.end else aws_background.BACKFILL_END_IST
    if not start_dt or not end_dt:
        logger.error("Missing window. Provide --start/--end or set BACKFILL_START_IST/BACKFILL_END_IST.")
        sys.exit(1)
    if start_dt > end_dt:
        logger.error(f"Invalid window: start {start_dt} is after end {end_dt}")
        sys.exit(1)

    if args.brand_index is not None:
        target_indices = [args.brand_index]
    elif aws_background.BACKFILL_BRAND_INDICES:
        target_indices = [i for i in aws_background.active_brand_indices if i in aws_background.BACKFILL_BRAND_INDICES]
    else:
        target_indices = aws_background.active_brand_indices
    if not target_indices:
        logger.error("No active brands available.")
        sys.exit(1)

    dates = list(_dates_between(start_dt, end_dt))
    logger.info(f"{'APPLY' if args.apply else 'DRY-RUN'} landing page tables: {len(target_indices)} brand(s), {len(dates)} date(s) ({dates[0]}..{dates[-1]})")
    for brand_index in target_indices:
        try:
            backfill_brand(brand_index, dates, args.apply)
        except Exception as e:
            logger.exception(f"Brand {brand_index} failed: {e}")


if __name__ == "__main__":
    main()
