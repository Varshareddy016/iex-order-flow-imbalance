# 04 Secondary data

## What this stage does

Adds a small secondary dataset to the IEX data and uses it to explain something
we saw in Phase 2: an unexplained burst of SPY activity around 8:30 AM ET.

Two reference tables are entered by hand from public information:

1. **`ref_symbols`**: what each of the five ETFs is (name, asset class, segment).
   It lets us compare equity ETFs (SPY, QQQ, IWM) with bond ETFs (EMB, VCSH).
2. **`ref_events`**: scheduled events on Sep 11, 2026: the US CPI release at
   8:30 AM ET (from the BLS release schedule) and the regular session open
   (9:30) and close (16:00). Times are stored in New York time and as UTC
   (`event_ts`).

One table is built by joining the events to the IEX data: 3. **`gold_event_minutes`**: for each symbol and each minute with messages, the
number of quote updates (`n_quotes`), trade reports (`n_trades`) and shares
traded (`shares`), plus `minutes_from_cpi`, the number of minutes from the
CPI release (negative before it).

## Input

- `workspace.default.silver_messages` (stage 02)
- `workspace.default.gold_trades` (stage 03), used only for the join check

## Output

- `workspace.default.ref_symbols`: 5 rows
- `workspace.default.ref_events`: 3 rows
- `workspace.default.gold_event_minutes`

## How to run

1. Run stages 01 to 03 first.
2. Import `04_secondary_data.py` (Workspace, then Import) and attach serverless
   compute.
3. Run all cells from top to bottom. The notebook drops and rewrites its
   tables, so it is safe to run again.

## How to check it worked

- The CPI event shows `event_ts` of 2026-09-11 12:30:00, the open 13:30:00 and
  the close 20:00:00 (UTC). New York was 4 hours behind UTC that day.
- The join check prints two equal numbers (26,312 and 26,312): every usable
  trade matches a symbol in `ref_symbols`, so none were lost.

## Result: the 8:30 bump is the CPI release

SPY, around the release (quote updates and trade reports per minute):

| Minutes from release | Time (ET) | Quote updates | Trade reports |
| -------------------- | --------- | ------------- | ------------- |
| -3                   | 8:27      | 1,002         | 0             |
| -1                   | 8:29      | 260           | 0             |
| 0                    | 8:30      | 1,692         | 11            |
| 1                    | 8:31      | 1,838         | 20            |
| 4                    | 8:34      | 1,458         | 5             |
| 8                    | 8:38      | 861           | 3             |
| 9                    | 8:39      | 9             | 0             |

A typical pre-market minute for SPY (8:00 to 8:24 ET) has about 305 quote
updates and 0.2 trade reports. In the minute of the release SPY had about 5.5
times as many quote updates, and about 6 times as many a minute later, with
trades going from almost none to 11 and then 20 per minute. Activity fades
over about 9 minutes. It also builds before the release (1,002 updates at 8:27,
about 3 times baseline), so traders position ahead of 8:30.

## Limitations

- One day and one event, with no control days, so the result is _consistent
  with_ the CPI release causing the burst, not proof of it.
- The reference tables are typed in by hand, not downloaded. The CPI figures
  themselves are not included, only the release time.
- Minutes with no messages at all are absent from `gold_event_minutes`, so
  averages for thin symbols (such as VCSH) over "active minutes" are overstated.
- `n_trades` counts all trade reports, including pre-market and flagged
  trades, unlike the `usable_trade` flag used in stage 03.
