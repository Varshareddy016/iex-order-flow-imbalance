# 07 Use cases

## What this stage does
Presents the project's results as three use cases. Each is a question a market
participant could ask, answered by a small summary table built from earlier
stages. No new models are trained here. The stage reads the results of stages 04
and 05 and turns them into findings with fixed rules, so the same numbers always
give the same wording.

| Use case | Question | Built from | Output table |
|---|---|---|---|
| 1. Price impact | When net buying or selling pressure arrives, how much does the price move, and over which time window is the link strongest? | `model_uc1_ols` (stage 05) | `uc1_summary` |
| 2. Next-trade direction | Can a model call whether the next trade is a buy or a sell better than "same as the last trade", and does order flow help? | `model_uc2_results` (stage 05) | `uc2_summary` |
| 3. CPI release | Did quote and trade activity jump at the 8:30 AM ET CPI release, and did stocks and bond ETFs react the same way? | `gold_event_minutes` (stage 04) | `uc3_summary` |

## Rules used for the findings
- **Use case 1.** The share of 1-second price changes explained by order flow
  is "large" if r2 is at least 0.30, "moderate" if at least 0.10, otherwise
  "small". Symbols with fewer than 2000 usable trades (about 5 per minute over
  the 390-minute session) are marked indicative only. We picked this cut-off
  after seeing the counts (EMB 1237, VCSH 409), so it is a judgment call.
- **Use case 2.** The evidence rating uses the same rule as stage 06: fewer
  than 300 test trades is "insufficient"; an AUC gain of at least 0.02 from
  adding order flow, or an order-flow-only AUC of at least 0.60, is "weak";
  otherwise "none". For each feature set the better of the two models is used.
  The stage checks that its ratings equal the stage 06 ratings.
- **Use case 3.** Quote updates per minute in the 25 minutes before 8:30 AM ET
  are compared with the first 5 minutes after. Minutes with no messages count as
  zero. "Clear jump" means at least 3 times the earlier rate; "jump from near
  zero" means fewer than 1 update per minute before; "none visible" means fewer
  than 1 update per minute after.

## Results

### Use case 1: price impact
| Symbol | r2, 1 second | r2, 10 seconds | r2, 1 minute | Cents per 1000 shares (1 s) | Share explained |
|---|---|---|---|---|---|
| IWM | 0.388 | 0.545 | 0.473 | 0.42 | large |
| SPY | 0.138 | 0.187 | 0.151 | 2.31 | moderate |
| QQQ | 0.124 | 0.068 | 0.003 | 1.60 | moderate |
| EMB | 0.013 | 0.575 | 0.736 | 0.11 | small (thin data) |
| VCSH | 0.001 | 0.000 | 0.471 | 0.01 | small (thin data) |

Order flow explains a large share of IWM's 1-second price changes and a moderate
share for SPY and QQQ. SPY moves about 2.3 cents per 1000 shares of net flow and
QQQ about 1.6, while IWM moves about 0.4. For the two bond ETFs the fit is
negligible at 1 second and larger over 1-minute windows, but that rests on only
1237 (EMB) and 409 (VCSH) trades, about 3 and 1 per minute, so it is indicative
only. This is an association within the same window, not a forecast.

### Use case 2: next-trade direction
| Symbol | Test trades | Accuracy, "same as last" | Accuracy with order flow | AUC, last trade only | AUC, both | Rating |
|---|---|---|---|---|---|---|
| SPY | 2732 | 0.782 | 0.755 | 0.782 | 0.786 | none |
| IWM | 1646 | 0.798 | 0.792 | 0.792 | 0.829 | weak |
| QQQ | 1116 | 0.730 | 0.728 | 0.722 | 0.748 | weak |
| EMB | 189 | 0.937 | 0.937 | 0.935 | 0.965 | insufficient |
| VCSH | 54 | 1.000 | 1.000 | not meaningful | not meaningful | insufficient |

No model beats "same as the last trade" on accuracy for any symbol. Adding order
flow raises AUC a little for IWM and QQQ, so it helps rank cases, but it does not
make the call more accurate. For SPY it adds nothing. EMB and VCSH have too few
test trades to conclude anything. Accuracy for "with order flow" is the better of
two models measured on the test trades, which slightly favors the model, and it
still does not beat the baseline.

### Use case 3: the CPI release
| Symbol | Quote updates per minute before | After (first 5 minutes) | Reaction | Busiest minute after release |
|---|---|---|---|---|
| SPY | 305.0 | 1645.6 | clear jump (5.4 times) | minute 1 (1838 updates) |
| EMB | 1.5 | 25.6 | clear jump (16.8 times) | minute 1 (62 updates) |
| IWM | 0.0 | 25.6 | jump from near zero | minute 0 (122 updates) |
| QQQ | 0.2 | 68.8 | jump from near zero | minute 15 (1768 updates) |
| VCSH | 0.6 | 0.0 | none visible | not applicable |

Quote activity jumped right after 8:30 AM ET for SPY, EMB and IWM, and the busiest
minute fell within the first minute or two. QQQ and IWM both show a one-minute burst
at the release (344 and 122 updates in minute 0); QQQ's 68.8 updates per minute in
the first five minutes comes entirely from that one minute. QQQ's much larger
activity starts around 8:41 AM ET, with its busiest minute at minute 15, and looks
like the pre-market build-up toward the open, not a reaction to the release. EMB's
reaction is in quotes only: it had no trades in the first 5 minutes. VCSH, the
short-term corporate bond ETF, showed no visible reaction. SPY's trades rose from 0.2
to 11 per minute.

## Limitations
- **One day, one event.** All three use cases rest on a single trading day with
  one CPI release and no comparison day, so the findings describe what happened
  that day. They do not show the release caused the activity.
- **Thin data for the bond ETFs.** EMB and VCSH have few trades, so their
  results are indicative only.
- **VCSH use case 2.** All 54 test trades went the same way as the trade before,
  so there is only one class and its AUC of 1.0 is not meaningful.
- **Quiet pre-market stretches.** In the pre-market, SPY has almost no messages
  from about 8:40 AM ET onward while QQQ is busy, and some minutes have no
  messages from any of the five symbols. We did not explain this. In the regular
  session (checked for 10:00 to 10:20 AM ET) all five symbols are active every
  minute and the source files show no gaps.
- **Trade direction is inferred.** IEX does not report who initiated a trade, so
  direction is inferred from the quote midpoint before the trade.

## Input
- `model_uc1_ols`, `model_uc2_results` (stage 05), `gold_event_minutes`,
  `ref_symbols` (stages 03 and 04), `ai_symbol_briefs` (stage 06, for the rating
  check)

## Output
- `workspace.default.uc1_summary`, `uc2_summary`, `uc3_summary`

## How to run
1. Run stages 01 to 06 first.
2. Import `07_use_cases.py` (Workspace, then Import) and attach serverless compute.
3. Run all cells from top to bottom. Each cell overwrites its table. Run it from
   the account that owns the model tables, because another account cannot
   overwrite them without the MODIFY permission.