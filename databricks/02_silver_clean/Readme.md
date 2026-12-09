# 02 Silver clean

## What this stage does
Turns the raw Bronze messages into analysis-ready tables in three steps. Only
six duplicate rows are deleted. Sessions and trade quality are labels, so every
rule stays reversible and countable.

1. **Clean the messages** (`silver_messages`). Remove rows identical to the
   previous row of the same symbol in file order (same timestamp, type, side,
   price, size, flags and trade_id). Add `session` from New York time: `pre`
   before 9:30, `regular` from 9:30 to 16:00, `after` from 16:00. Add
   `usable_trade`: a trade report in the regular session with the
   extended-hours and odd-lot flag bits (0x60) clear.
2. **Rebuild the order book** (`silver_book_raw`). For each symbol, replay the
   price-level updates in original order. A level is set to the update's size
   and removed when the size is 0. A book state (best bid, best ask and their
   sizes) is recorded only after an update with `flags` of 1, which marks the
   end of an event. `state_idx` numbers the states in order.
3. **Compute order-flow imbalance** (`silver_book_states`). For each state,
   compare it with the previous state of the same symbol, following Cont,
   Kukanov and Stoikov (2014): the bid side adds the current size if the best
   bid did not fall and subtracts the previous size if it did not rise, and the
   ask side mirrors this. OFI is the bid part minus the ask part. The table also
   has the mid-price, the spread, the session and the change in mid-price. OFI
   is null for a symbol's first state and for states where a side of the book is
   empty.

## Input
- `workspace.default.bronze_deep_messages` (from stage 01)

## Output
- `workspace.default.silver_messages`: 7,867,428 rows
- `workspace.default.silver_book_raw`: 7,451,501 book states
- `workspace.default.silver_book_states`: the same states with OFI, mid,
  spread, session and dmid

## How to run
1. Run stage 01 first.
2. Import `02_silver_clean.py` (Workspace, then Import) and attach serverless
   compute.
3. Run all cells from top to bottom. The book rebuild is the slowest step,
   because it replays one symbol per task.
4. If you re-run the book rebuild, keep the `DROP TABLE` line before the save.
   Delta rejects an overwrite when the columns change.

## How to check it worked
These match the Phase 2 pipeline:
- The duplicate count prints 6.
- `silver_messages` has 7,867,428 rows, of which 39,096 are trade reports and
  26,312 are usable trades.
- `silver_book_raw` has 7,451,501 states. That is 7,828,332 quote updates
  after removing duplicates, minus 376,831 mid-event updates.
- For SPY in the regular session before 15:59, 2,219,046 states have an OFI
  value, and 21.75% of them have OFI exactly 0.

## Limitation
All data is one trading day (Sep 11, 2026).