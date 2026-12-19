from __future__ import annotations

import argparse
import os
import signal
import sys
import threading
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

sys.path.insert(0, str(Path(__file__).resolve().parent / "src"))

from fmslist import FindMeStoreItemList, Period

from fms_sync.db import CatalogDB
from fms_sync.sheet import sync_to_google_sheet


@contextmanager
def _exclusive_lock(lock_path: Path) -> Iterator[bool]:
    """Cross-platform non-blocking file lock to prevent overlapping cron runs."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    fp = open(lock_path, "a+", encoding="utf-8")
    acquired = False
    try:
        if os.name == "nt":
            import msvcrt

            try:
                msvcrt.locking(fp.fileno(), msvcrt.LK_NBLCK, 1)
                acquired = True
            except OSError:
                acquired = False
        else:
            import fcntl

            try:
                fcntl.flock(fp.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                acquired = True
            except OSError:
                acquired = False
        yield acquired
    finally:
        if acquired:
            if os.name == "nt":
                import msvcrt

                try:
                    fp.seek(0)
                    msvcrt.locking(fp.fileno(), msvcrt.LK_UNLCK, 1)
                except OSError:
                    pass
            else:
                import fcntl

                try:
                    fcntl.flock(fp.fileno(), fcntl.LOCK_UN)
                except OSError:
                    pass
        fp.close()


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Sync FindMeStore catalog into SQLite and optionally Google Sheets."
    )
    parser.add_argument(
        "--db",
        type=str,
        default="catalog.db",
        help="Path to the SQLite catalog database (default: catalog.db).",
    )
    parser.add_argument(
        "--sheet_id",
        type=str,
        default=None,
        help="Optional Google Sheet ID to sync after updating SQLite.",
    )
    parser.add_argument(
        "--service_account",
        type=str,
        default="service_account.json",
        help="Path to Google API service_account.json (default: service_account.json).",
    )
    parser.add_argument(
        "--seed-only",
        action="store_true",
        help="Update snapshot without emitting catalog_events.",
    )
    parser.add_argument(
        "--interval_minutes",
        type=float,
        default=0,
        help="If > 0, run continuously every N minutes (useful for Docker containers).",
    )
    return parser


def run_once(args: argparse.Namespace) -> bool:
    """Execute a single sync cycle. Returns True on success, False on failure."""
    lock_path = Path(args.db).with_suffix(".lock")

    with _exclusive_lock(lock_path) as acquired:
        if not acquired:
            print(
                f"Another fms-sync instance is already running (lock: {lock_path}). Skipping."
            )
            return True

        db = CatalogDB(args.db)
        known_preorders = db.get_known_preorder_periods()

        print(
            f"Fetching items from FindMeStore "
            f"(skipping preorder HTML fetch for {len(known_preorders)} cached items)..."
        )
        fms = FindMeStoreItemList()
        try:
            items = fms.get_items(
                fill_quantity=True,
                fill_preorder_period=True,
                skip_preorder_ids=known_preorders.keys(),
            )
        except Exception as exc:
            db.record_failed_sync(f"{type(exc).__name__}: {exc}")
            print(f"Sync aborted due to error: {exc}", file=sys.stderr)
            return False

        # Deduplicate by item.id in case Shopify pagination shifts during a live product drop
        deduped_items = list({item.id: item for item in items}.values())
        if len(deduped_items) != len(items):
            print(
                f"Deduplicated {len(items) - len(deduped_items)} duplicate item(s) from pagination shift."
            )
        items = deduped_items

        for item in items:
            if item.preorder_period is None and item.id in known_preorders:
                start_dt, end_dt = known_preorders[item.id]
                item.preorder_period = Period(start_dt, end_dt)
        print(f"Fetched {len(items)} unique items.")

        summary = db.sync_items(items, suppress_events=args.seed_only)
        print(
            f"SQLite sync #{summary.sync_run_id} complete: "
            f"{summary.item_count} items, {summary.variant_count} variants, "
            f"{summary.event_count} events (seeded={summary.seeded}, breakdown={summary.events_by_type})."
        )

        # Fetch and sync collections AFTER item events so `new_collection` notifications are posted last
        try:
            collections = fms.get_collections()
            col_seeded, col_events = db.sync_collections(
                collections,
                sync_run_id=summary.sync_run_id,
                suppress_events=args.seed_only,
            )
            print(
                f"Collections sync complete: {len(collections)} collections, "
                f"{col_events} new_collection events (seeded={col_seeded})."
            )
        except Exception as exc:
            print(f"Collections sync skipped due to error: {exc}", file=sys.stderr)

        if args.sheet_id:
            print(f"Syncing to Google Sheet {args.sheet_id}...")
            try:
                row_count = sync_to_google_sheet(
                    items,
                    sheet_id=args.sheet_id,
                    service_account_path=args.service_account,
                )
                print(f"Google Sheet updated with {row_count} variant rows.")
            except Exception as exc:
                print(f"Google Sheet sync failed: {exc}", file=sys.stderr)
                return False

    return True


def main() -> None:
    args = build_parser().parse_args()
    interval = float(args.interval_minutes)

    if interval <= 0:
        ok = run_once(args)
        if not ok:
            sys.exit(1)
        return

    stop_event = threading.Event()

    def _handle_stop(signum: int, _frame: object) -> None:
        print(f"Received signal {signum}, shutting down fms-sync loop...")
        stop_event.set()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    print(f"Starting fms-sync loop (interval={interval:g} minutes)...")
    while not stop_event.is_set():
        run_once(args)
        if stop_event.wait(interval * 60.0):
            break
    print("fms-sync stopped cleanly.")


if __name__ == "__main__":
    main()
