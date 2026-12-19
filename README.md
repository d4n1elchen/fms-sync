# fms-sync

FindMeStore catalog indexer, change event recorder (SQLite), and optional Google Sheets sync.

## Architecture

- Fetches the latest catalog, inventory quantities, and preorder periods via `fmslist`.
- Upserts items and variants into a SQLite database (`catalog.db`, WAL mode) and appends change events (`new_item`, `sold_out`, `restock`, `stock_change`) to `catalog_events` for downstream consumers such as `fms-discord-bot-v2`.
- On the first run (empty database), seeds the snapshot without emitting events.
- Optionally syncs the latest catalog to Google Sheets without clearing the sheet beforehand (overwrites `A1` first, then clears any trailing rows).

## Usage

```bash
# Sync SQLite catalog only
python main.py --db ../data/catalog.db

# Sync SQLite catalog + Google Sheet
python main.py --db ../data/catalog.db --sheet_id YOUR_SHEET_ID --service_account service_account.json
```

## Testing

```bash
python -m unittest discover -s tests
```
