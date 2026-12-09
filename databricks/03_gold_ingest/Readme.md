# 03 Gold build

## What this stage does
Builds the two modeling tables from the Silver book states. Both are rebuilt
from scratch each run.

1. *Window table* (gold_ofi_windows), for use case 1 (does order-flow
   imbalance explain the price change in the same window?). Regular-session
   book states are grouped into 1-second, 10-second and 1-minute windows for
   each symbol. For each window it stores the summed OFI (ofi_sum), the last
   mid-price (mid_end) and the change in mid-price from the previous window
   (dmid_w). Windows from 15:59 onward are dropped to stay clear of the close.
   Windows with no book updates do not exist, so dmid_w is measured from the
   last window that does.
2. *Trade table* (gold_trades), for use case 2 (can order flow predict the
   direction of the next trade?). One row per usable trade, with features
   computed only from book states strictly before the trade:
   - dir: the inferred trade direction. IEX does not give the aggressor side,
     so it is the sign of (trade price minus the quote mid-price just before the
     trade): +1 buy, -1 sell, 0 tie.
   - ofi_1s, ofi_100ms, ofi_10ms, ofi_1ms: OFI summed over the window
     that ends right before the trade.
   - ofi_gap10, ofi_gap100, ofi_gap500: OFI over the 1 second before the
     trade, but stopping 10, 100 or 500 ms early. These leave a gap, so they
     cannot contain the trade's own book update. They are the leakage check from
     Phase 2.
   - depth_imb: (best bid size minus best ask size) divided by their sum,
     just before the trade.
   - mid_before, spread_before, bid_size_before, ask_size_before: the
     book just before the trade.
   - prev_dir: the direction of the previous usable trade of the same symbol.

How the trade features are found: Spark has no built-in "as-of join", so the
notebook puts book states and look-up rows (one per trade per moment of
interest) on one timeline, ordered by time, and carries the latest state
forward to each look-up row. The running OFI total makes any window a simple
subtraction of two look-ups.

## Input
- workspace.default.silver_book_states (stage 02)
- workspace.default.silver_messages (stage 02), for the usable trades

## Output
- workspace.default.gold_ofi_windows
- workspace.default.gold_trades_base: the usable trades with a stable trade_key
- workspace.default.gold_trades: 26,312 rows, one per usable trade

## How to run
1. Run stages 01 and 02 first.
2. Import 03_gold_build.py (Workspace, then Import) and attach serverless
   compute.
3. Run all cells from top to bottom. The notebook drops and rewrites its tables,
   so it is safe to run again.

## How to check it worked
These match the Phase 2 results (results/window_table.csv and
results/direction_table.csv).

Number of windows in gold_ofi_windows:

| Window | SPY | QQQ | IWM | EMB | VCSH |
|---|---|---|---|---|---|
| 1 s | 23,280 | 23,338 | 23,132 | 12,462 | 6,859 |
| 10 s | 2,333 | 2,333 | 2,333 | 2,228 | 2,017 |
| 1 min | 388 | 388 | 388 | 388 | 388 |

The last cell recomputes the Phase 2 hit rate from gold_trades: the share of
trades where the sign of ofi_1s matches dir, among trades with a direction
and a non-zero OFI.

| Symbol | Trades with a direction | Hit rate | Trades scored |
|---|---|---|---|
| EMB | 717 | 0.603 | 464 |
| IWM | 6,392 | 0.497 | 6,323 |
| QQQ | 4,109 | 0.487 | 4,080 |
| SPY | 10,158 | 0.446 | 10,065 |
| VCSH | 220 | 0.565 | 115 |

## Limitation
All data is one trading day (Sep 11, 2026). Models in stage 05 therefore split
the day in time order and cannot be tested on other days.