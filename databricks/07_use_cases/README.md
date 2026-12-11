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
share for SPY and QQQ. SPY moves about 2.3