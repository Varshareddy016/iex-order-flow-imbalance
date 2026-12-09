# 01 Bronze ingest

## What this stage does

Loads the parsed IEX DEEP messages for 5 symbols (SPY, QQQ, IWM, EMB, VCSH) on
Sep 11, 2026 into a Delta table, without cleaning anything. Bronze keeps the
data exactly as parsed. It adds two columns, `src_file` and `src_row`, which
record where each message came from.

## Why `src_file` and `src_row`

Spark does not guarantee row order. The order-book rebuild in the Silver stage
must replay messages in their original order. `src_row` is the row position
inside each part file, and `(src_file, src_row)` restores the original order.
We checked that rows of `part_0000.parquet` come back in the right order.

## Input

- 79 Parquet parts (`part_0000.parquet` to `part_0078.parquet`) at
  `/Volumes/workspace/default/iex/bronze_20260911/`
- The parts were produced once in Phase 2 from the 11.6 GB raw pcap (parsing
  took about 10 hours, see `src/data_access.py`) and uploaded to the volume.

## Output

- Table `workspace.default.bronze_deep_messages`: 7,867,434 rows, the parsed
  message columns (symbol, timestamp, type, side, price, size, flags,
  trade_id) plus `src_file` and `src_row`.

## How to run

1. In Databricks, open Catalog, then workspace, then default. Create a volume
   named `iex` if it does not exist.
2. Inside the volume, create the folder `bronze_20260911` and upload the 79
   Parquet parts.
3. Import `01_bronze_ingest.py` (Workspace, then Import) and attach serverless
   compute.
4. Run all cells from top to bottom.

## How to check it worked

- The first cell prints a row count of 7,867,434, the same as the Phase 2
  parser output.
- The second cell shows the first rows of `part_0000.parquet` in `src_row` order.
- The last cell prints the row count of the saved table, which must also be
  7,867,434.
