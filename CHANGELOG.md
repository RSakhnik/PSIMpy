# Changelog

## 0.4.1

- Added `export_search` for resumable paged search with a deduplicated JSONL
  result and offline reconstruction from the search ledger.
- Compare property CSV model versions in UTC at 100 ns precision while
  preserving the CSV values. Property and relation batches also accept
  equivalent version tags on their input elements.
