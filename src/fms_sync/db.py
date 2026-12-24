from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Sequence


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS sync_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    item_count INTEGER NOT NULL DEFAULT 0,
    variant_count INTEGER NOT NULL DEFAULT 0,
    event_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL,
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS items (
    id INTEGER PRIMARY KEY,
    title TEXT NOT NULL,
    vendor TEXT NOT NULL,
    link TEXT NOT NULL,
    product_type TEXT NOT NULL,
    image_url TEXT,
    published_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    preorder_start TEXT,
    preorder_end TEXT,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS variants (
    id INTEGER PRIMARY KEY,
    item_id INTEGER NOT NULL REFERENCES items(id),
    name TEXT NOT NULL,
    price TEXT NOT NULL,
    available INTEGER NOT NULL,
    quantity INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 1
);

CREATE TABLE IF NOT EXISTS catalog_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    sync_run_id INTEGER NOT NULL REFERENCES sync_runs(id),
    event_type TEXT NOT NULL,
    item_id INTEGER NOT NULL,
    variant_id INTEGER,
    old_available INTEGER,
    new_available INTEGER,
    old_quantity INTEGER,
    new_quantity INTEGER,
    created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS collections (
    id INTEGER PRIMARY KEY,
    handle TEXT NOT NULL,
    title TEXT NOT NULL,
    link TEXT NOT NULL,
    image_url TEXT,
    products_count INTEGER NOT NULL DEFAULT 0,
    published_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    first_seen_at TEXT NOT NULL,
    last_seen_at TEXT NOT NULL,
    is_active INTEGER NOT NULL DEFAULT 1
);

CREATE INDEX IF NOT EXISTS idx_variants_item_id ON variants(item_id);
CREATE INDEX IF NOT EXISTS idx_items_vendor ON items(vendor);
CREATE INDEX IF NOT EXISTS idx_items_preorder_end ON items(preorder_end);
CREATE INDEX IF NOT EXISTS idx_events_item_id ON catalog_events(item_id);
CREATE INDEX IF NOT EXISTS idx_events_type ON catalog_events(event_type);
"""


def _iso_utc(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.isoformat()


@dataclass(frozen=True)
class SyncSummary:
    sync_run_id: int
    seeded: bool
    item_count: int
    variant_count: int
    event_count: int
    events_by_type: dict[str, int]


class CatalogDB:
    """Single-writer SQLite store for FindMeStore catalog snapshots and change events."""

    def __init__(self, db_path: str | Path):
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_db()

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.execute("PRAGMA busy_timeout=5000;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_db(self) -> None:
        with self._connect() as conn:
            conn.executescript(SCHEMA_SQL)

    def record_failed_sync(self, error_message: str, *, now: datetime | None = None) -> int:
        """Record a failed sync run without modifying items/variants/events."""
        now_iso = _iso_utc(now or datetime.now(timezone.utc))
        assert now_iso is not None
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT INTO sync_runs (started_at, finished_at, status, error_message)
                VALUES (?, ?, 'error', ?)
                """,
                (now_iso, now_iso, error_message[:500]),
            )
            return int(cur.lastrowid)

    def get_known_preorder_periods(self) -> dict[int, tuple[datetime, datetime]]:
        """Return item_id -> (preorder_start, preorder_end) already stored in catalog.db."""
        with self._connect() as conn:
            rows = conn.execute(
                """
                SELECT id, preorder_start, preorder_end
                FROM items
                WHERE preorder_start IS NOT NULL AND preorder_end IS NOT NULL
                """
            ).fetchall()
        result: dict[int, tuple[datetime, datetime]] = {}
        for r in rows:
            result[int(r["id"])] = (
                datetime.fromisoformat(str(r["preorder_start"])),
                datetime.fromisoformat(str(r["preorder_end"])),
            )
        return result

    def sync_items(
        self,
        items: Sequence[Any],
        *,
        now: datetime | None = None,
        suppress_events: bool = False,
    ) -> SyncSummary:
        """Upsert fetched ItemDetails into SQLite and record diff events atomically."""
        now_dt = now or datetime.now(timezone.utc)
        now_iso = _iso_utc(now_dt)
        assert now_iso is not None

        with self._connect() as conn:
            cur = conn.execute(
                "INSERT INTO sync_runs (started_at, status) VALUES (?, 'running')",
                (now_iso,),
            )
            sync_run_id = int(cur.lastrowid)

            existing_items = {
                row["id"]: row
                for row in conn.execute(
                    "SELECT id, first_seen_at, preorder_start, preorder_end FROM items"
                ).fetchall()
            }
            existing_variants = {
                row["id"]: row
                for row in conn.execute(
                    "SELECT id, item_id, available, quantity FROM variants"
                ).fetchall()
            }

            is_initial_seed = len(existing_items) == 0
            emit_events = (not is_initial_seed) and (not suppress_events)

            seen_item_ids: set[int] = set()
            seen_variant_ids: set[int] = set()
            events: list[tuple[Any, ...]] = []
            events_by_type: dict[str, int] = {}

            def record_event(
                event_type: str,
                item_id: int,
                variant_id: int | None = None,
                old_available: int | None = None,
                new_available: int | None = None,
                old_quantity: int | None = None,
                new_quantity: int | None = None,
            ) -> None:
                if not emit_events:
                    return
                events.append(
                    (
                        sync_run_id,
                        event_type,
                        item_id,
                        variant_id,
                        old_available,
                        new_available,
                        old_quantity,
                        new_quantity,
                        now_iso,
                    )
                )
                events_by_type[event_type] = events_by_type.get(event_type, 0) + 1

            for item in items:
                seen_item_ids.add(item.id)
                is_new_item = item.id not in existing_items
                first_seen_at = (
                    now_iso if is_new_item else existing_items[item.id]["first_seen_at"]
                )
                image_url = item.image_urls[0] if getattr(item, "image_urls", None) else None
                preorder_start = (
                    _iso_utc(item.preorder_period.start_time)
                    if item.preorder_period
                    else (
                        existing_items[item.id]["preorder_start"]
                        if not is_new_item
                        else None
                    )
                )
                preorder_end = (
                    _iso_utc(item.preorder_period.end_time)
                    if item.preorder_period
                    else (
                        existing_items[item.id]["preorder_end"]
                        if not is_new_item
                        else None
                    )
                )

                conn.execute(
                    """
                    INSERT INTO items (
                        id, title, vendor, link, product_type, image_url,
                        published_at, created_at, preorder_start, preorder_end,
                        first_seen_at, last_seen_at, is_active
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                    ON CONFLICT(id) DO UPDATE SET
                        title = excluded.title,
                        vendor = excluded.vendor,
                        link = excluded.link,
                        product_type = excluded.product_type,
                        image_url = excluded.image_url,
                        published_at = excluded.published_at,
                        created_at = excluded.created_at,
                        preorder_start = excluded.preorder_start,
                        preorder_end = excluded.preorder_end,
                        last_seen_at = excluded.last_seen_at,
                        is_active = 1
                    """,
                    (
                        item.id,
                        item.title,
                        item.vendor,
                        item.link,
                        item.product_type,
                        image_url,
                        _iso_utc(item.published_at),
                        _iso_utc(item.created_at),
                        preorder_start,
                        preorder_end,
                        first_seen_at,
                        now_iso,
                    ),
                )

                if is_new_item:
                    record_event("new_item", item.id)

                for variant in item.variants:
                    seen_variant_ids.add(variant.id)
                    new_avail = 1 if variant.available else 0
                    new_qty = int(variant.quantity)
                    old_var = existing_variants.get(variant.id)

                    conn.execute(
                        """
                        INSERT INTO variants (
                            id, item_id, name, price, available, quantity,
                            created_at, last_seen_at, is_active
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 1)
                        ON CONFLICT(id) DO UPDATE SET
                            item_id = excluded.item_id,
                            name = excluded.name,
                            price = excluded.price,
                            available = excluded.available,
                            quantity = excluded.quantity,
                            created_at = excluded.created_at,
                            last_seen_at = excluded.last_seen_at,
                            is_active = 1
                        """,
                        (
                            variant.id,
                            item.id,
                            variant.name,
                            str(variant.price),
                            new_avail,
                            new_qty,
                            _iso_utc(variant.created_at),
                            now_iso,
                        ),
                    )

                    if is_new_item:
                        continue

                    if old_var is None:
                        if new_avail == 1 and new_qty > 0:
                            record_event(
                                "stock_change",
                                item.id,
                                variant.id,
                                None,
                                new_avail,
                                None,
                                new_qty,
                            )
                        continue

                    old_avail = int(old_var["available"])
                    old_qty = int(old_var["quantity"])

                    if old_avail == 1 and new_avail == 0:
                        record_event(
                            "sold_out",
                            item.id,
                            variant.id,
                            old_avail,
                            new_avail,
                            old_qty,
                            new_qty,
                        )
                    elif (old_avail == 0 and new_avail == 1) or (
                        old_avail == 1 and new_avail == 1 and old_qty == 0 and new_qty > 0
                    ):
                        record_event(
                            "restock",
                            item.id,
                            variant.id,
                            old_avail,
                            new_avail,
                            old_qty,
                            new_qty,
                        )
                    elif old_avail == 1 and new_avail == 1 and old_qty != new_qty:
                        record_event(
                            "stock_change",
                            item.id,
                            variant.id,
                            old_avail,
                            new_avail,
                            old_qty,
                            new_qty,
                        )

            # Mark disappeared items/variants inactive (only if we actually fetched items)
            if seen_item_ids:
                inactive_items = [
                    (item_id,)
                    for item_id in existing_items
                    if item_id not in seen_item_ids
                ]
                if inactive_items:
                    conn.executemany(
                        "UPDATE items SET is_active = 0 WHERE id = ?", inactive_items
                    )

                inactive_variants = [
                    (variant_id,)
                    for variant_id in existing_variants
                    if variant_id not in seen_variant_ids
                ]
                if inactive_variants:
                    conn.executemany(
                        "UPDATE variants SET is_active = 0 WHERE id = ?",
                        inactive_variants,
                    )

            if events:
                conn.executemany(
                    """
                    INSERT INTO catalog_events (
                        sync_run_id, event_type, item_id, variant_id,
                        old_available, new_available, old_quantity, new_quantity,
                        created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    events,
                )

            finished_iso = _iso_utc(datetime.now(timezone.utc))
            conn.execute(
                """
                UPDATE sync_runs
                SET finished_at = ?, item_count = ?, variant_count = ?,
                    event_count = ?, status = 'ok'
                WHERE id = ?
                """,
                (
                    finished_iso,
                    len(seen_item_ids),
                    len(seen_variant_ids),
                    len(events),
                    sync_run_id,
                ),
            )

        return SyncSummary(
            sync_run_id=sync_run_id,
            seeded=is_initial_seed,
            item_count=len(seen_item_ids),
            variant_count=len(seen_variant_ids),
            event_count=len(events),
            events_by_type=events_by_type,
        )

    def sync_collections(
        self,
        collections: Sequence[Any],
        *,
        sync_run_id: int,
        now: datetime | None = None,
        suppress_events: bool = False,
    ) -> tuple[bool, int]:
        """
        Upsert Shopify collections and emit `new_collection` events AFTER item events.
        Returns (seeded, new_collection_event_count).
        """
        now_iso = _iso_utc(now or datetime.now(timezone.utc))
        assert now_iso is not None

        with self._connect() as conn:
            existing = {
                row["id"]: row
                for row in conn.execute(
                    "SELECT id, first_seen_at, products_count, image_url FROM collections"
                ).fetchall()
            }
            is_initial_seed = len(existing) == 0
            emit_events = (not is_initial_seed) and (not suppress_events)

            seen_ids: set[int] = set()
            events: list[tuple[Any, ...]] = []

            for col in collections:
                seen_ids.add(col.id)
                old_row = existing.get(col.id)
                is_new = old_row is None
                first_seen_at = now_iso if is_new else old_row["first_seen_at"]
                products_count = int(col.products_count)
                old_image_url = old_row["image_url"] if old_row is not None else None

                conn.execute(
                    """
                    INSERT INTO collections (
                        id, handle, title, link, image_url, products_count,
                        published_at, updated_at, first_seen_at, last_seen_at, is_active
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)
                    ON CONFLICT(id) DO UPDATE SET
                        handle = excluded.handle,
                        title = excluded.title,
                        link = excluded.link,
                        image_url = COALESCE(excluded.image_url, collections.image_url),
                        products_count = excluded.products_count,
                        published_at = excluded.published_at,
                        updated_at = excluded.updated_at,
                        last_seen_at = excluded.last_seen_at,
                        is_active = 1
                    """,
                    (
                        col.id,
                        col.handle,
                        col.title,
                        col.link,
                        col.image_url,
                        products_count,
                        _iso_utc(col.published_at),
                        _iso_utc(col.updated_at),
                        first_seen_at,
                        now_iso,
                    ),
                )

                became_populated = (
                    (not is_new)
                    and int(old_row["products_count"]) == 0
                    and products_count > 0
                )
                became_featured = (
                    (not is_new)
                    and (not old_image_url)
                    and bool(col.image_url)
                    and products_count > 0
                )
                if emit_events and (
                    (is_new and products_count > 0)
                    or became_populated
                    or became_featured
                ):
                    events.append(
                        (
                            sync_run_id,
                            "new_collection",
                            col.id,
                            None,
                            None,
                            None,
                            None,
                            products_count,
                            now_iso,
                        )
                    )

            if seen_ids:
                inactive = [(cid,) for cid in existing if cid not in seen_ids]
                if inactive:
                    conn.executemany(
                        "UPDATE collections SET is_active = 0 WHERE id = ?", inactive
                    )

            if events:
                conn.executemany(
                    """
                    INSERT INTO catalog_events (
                        sync_run_id, event_type, item_id, variant_id,
                        old_available, new_available, old_quantity, new_quantity,
                        created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    events,
                )
                conn.execute(
                    "UPDATE sync_runs SET event_count = event_count + ? WHERE id = ?",
                    (len(events), sync_run_id),
                )

        return is_initial_seed, len(events)
