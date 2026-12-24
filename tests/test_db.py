from __future__ import annotations

import sqlite3
import sys
import tempfile
import unittest
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from fms_sync.db import CatalogDB


@dataclass
class FakePeriod:
    start_time: datetime
    end_time: datetime


@dataclass
class FakeVariant:
    id: int
    name: str
    price: str
    available: bool
    quantity: int
    created_at: datetime


@dataclass
class FakeItem:
    id: int
    title: str
    vendor: str
    image_urls: list[str]
    link: str
    product_type: str
    published_at: datetime
    created_at: datetime
    variants: list[FakeVariant]
    preorder_period: FakePeriod | None = None


def make_item(
    item_id: int,
    title: str,
    variants: list[FakeVariant],
    vendor: str = "KAF",
    preorder_period: FakePeriod | None = None,
) -> FakeItem:
    t = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    return FakeItem(
        id=item_id,
        title=title,
        vendor=vendor,
        image_urls=[f"https://example.com/{item_id}.jpg"],
        link=f"https://findmestore.thinkr.jp/products/{item_id}",
        product_type="Goods",
        published_at=t,
        created_at=t,
        variants=variants,
        preorder_period=preorder_period,
    )


def make_variant(vid: int, available: bool, quantity: int, name: str = "M") -> FakeVariant:
    t = datetime(2026, 12, 1, 0, 0, tzinfo=timezone.utc)
    return FakeVariant(
        id=vid,
        name=name,
        price="3500",
        available=available,
        quantity=quantity,
        created_at=t,
    )


class CatalogDBTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "catalog.db"
        self.db = CatalogDB(self.db_path)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _fetch_events(self) -> list[sqlite3.Row]:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        try:
            return conn.execute("SELECT * FROM catalog_events ORDER BY id").fetchall()
        finally:
            conn.close()

    def test_initial_seed_emits_no_events(self) -> None:
        items = [make_item(1, "Shirt", [make_variant(101, True, 100)])]
        summary = self.db.sync_items(items)
        self.assertTrue(summary.seeded)
        self.assertEqual(summary.event_count, 0)
        self.assertEqual(len(self._fetch_events()), 0)

    def test_diff_events_new_item_sold_out_restock_stock_change(self) -> None:
        # Run 1: seed
        self.db.sync_items(
            [
                make_item(
                    1,
                    "Shirt",
                    [
                        make_variant(101, True, 60, "M"),
                        make_variant(102, True, 5, "L"),
                        make_variant(103, False, 0, "XL"),
                    ],
                )
            ]
        )

        # Run 2: 101 drops to 45 (stock_change), 102 sells out, 103 restocks, item 2 added
        summary = self.db.sync_items(
            [
                make_item(
                    1,
                    "Shirt",
                    [
                        make_variant(101, True, 45, "M"),
                        make_variant(102, False, 0, "L"),
                        make_variant(103, True, 20, "XL"),
                    ],
                ),
                make_item(2, "New Hoodie", [make_variant(201, True, 30, "")]),
            ]
        )

        self.assertFalse(summary.seeded)
        self.assertEqual(summary.event_count, 4)
        events = self._fetch_events()
        by_type = {e["event_type"]: e for e in events}
        self.assertIn("stock_change", by_type)
        self.assertEqual(by_type["stock_change"]["old_quantity"], 60)
        self.assertEqual(by_type["stock_change"]["new_quantity"], 45)
        self.assertIn("sold_out", by_type)
        self.assertEqual(by_type["sold_out"]["variant_id"], 102)
        self.assertIn("restock", by_type)
        self.assertEqual(by_type["restock"]["variant_id"], 103)
        self.assertIn("new_item", by_type)
        self.assertEqual(by_type["new_item"]["item_id"], 2)

    def test_collection_became_featured_emits_once_and_preserves_banner(self) -> None:
        @dataclass
        class FakeCollection:
            id: int
            handle: str
            title: str
            link: str
            image_url: str | None
            products_count: int
            published_at: datetime
            updated_at: datetime

        t = datetime(2026, 12, 16, 7, 0, tzinfo=timezone.utc)
        summary = self.db.sync_items([make_item(1, "BD", [make_variant(101, True, 50)])])

        # Seed: pre-created collection with products_count=2 and no banner yet
        seeded, cnt = self.db.sync_collections(
            [
                FakeCollection(
                    id=500,
                    handle="fukakai3",
                    title="不可解参再販",
                    link="https://findmestore.thinkr.jp/collections/fukakai3",
                    image_url=None,
                    products_count=2,
                    published_at=t,
                    updated_at=t,
                )
            ],
            sync_run_id=summary.sync_run_id,
        )
        self.assertTrue(seeded)
        self.assertEqual(cnt, 0)

        # Launch: banner appears on homepage slider -> emits 1 new_collection event
        seeded, cnt = self.db.sync_collections(
            [
                FakeCollection(
                    id=500,
                    handle="fukakai3",
                    title="不可解参再販",
                    link="https://findmestore.thinkr.jp/collections/fukakai3",
                    image_url="https://cdn.example.com/hukakai.jpg",
                    products_count=2,
                    published_at=t,
                    updated_at=t,
                )
            ],
            sync_run_id=summary.sync_run_id,
        )
        self.assertFalse(seeded)
        self.assertEqual(cnt, 1)

        # Later: banner leaves homepage slider (None) and comes back -> preserved, no duplicate event
        _, cnt2 = self.db.sync_collections(
            [
                FakeCollection(
                    id=500,
                    handle="fukakai3",
                    title="不可解参再販",
                    link="https://findmestore.thinkr.jp/collections/fukakai3",
                    image_url=None,
                    products_count=2,
                    published_at=t,
                    updated_at=t,
                )
            ],
            sync_run_id=summary.sync_run_id,
        )
        self.assertEqual(cnt2, 0)
        _, cnt3 = self.db.sync_collections(
            [
                FakeCollection(
                    id=500,
                    handle="fukakai3",
                    title="不可解参再販",
                    link="https://findmestore.thinkr.jp/collections/fukakai3",
                    image_url="https://cdn.example.com/hukakai.jpg",
                    products_count=2,
                    published_at=t,
                    updated_at=t,
                )
            ],
            sync_run_id=summary.sync_run_id,
        )
        self.assertEqual(cnt3, 0)


if __name__ == "__main__":
    unittest.main()
