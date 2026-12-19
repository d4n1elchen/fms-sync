from __future__ import annotations

import datetime
from typing import Any, Sequence

import gspread
import pytz


def build_sheet_rows(items: Sequence[Any], now: datetime.datetime | None = None) -> list[list[Any]]:
    """Build 2D rows matching the FindMeStore Google Sheet layout."""
    now_utc = (now or datetime.datetime.now(pytz.utc)).astimezone(pytz.utc)
    headers = [
        "ID",
        "Title",
        "Product Type",
        "Vendor",
        "Link",
        "Published At",
        "Variant",
        "Price",
        "Available",
        "Quantity",
        "Preorder Start",
        "Preorder End",
        now_utc.strftime("%Y-%m-%d %H:%M:%S%z"),
    ]
    rows: list[list[Any]] = [headers]
    for item in items:
        for variant in item.variants:
            rows.append(
                [
                    variant.id,
                    item.title,
                    item.product_type,
                    item.vendor,
                    item.link,
                    item.published_at.strftime("%Y-%m-%d %H:%M:%S%z"),
                    variant.name if variant.name else "-",
                    variant.price,
                    variant.available,
                    variant.quantity,
                    (
                        item.preorder_period.start_time.strftime("%Y-%m-%d %H:%M%z")
                        if item.preorder_period
                        else ""
                    ),
                    (
                        item.preorder_period.end_time.strftime("%Y-%m-%d %H:%M%z")
                        if item.preorder_period
                        else ""
                    ),
                ]
            )
    return rows


def sync_to_google_sheet(
    items: Sequence[Any],
    sheet_id: str,
    service_account_path: str = "service_account.json",
) -> int:
    """Overwrite sheet1 safely without clearing the entire sheet first."""
    gc = gspread.service_account(filename=service_account_path)
    wks = gc.open_by_key(sheet_id).sheet1

    rows = build_sheet_rows(items)
    existing_row_count = wks.row_count

    wks.update(rows, "A1")
    if existing_row_count > len(rows):
        wks.batch_clear([f"A{len(rows) + 1}:M{existing_row_count}"])

    wks.format("1:1", {"textFormat": {"bold": True}})
    return len(rows) - 1
