# 05 Modeling

## What this stage does
Two modeling tasks on the Gold tables, with several attempts each, a fixed
evaluation, and a comparison.

**Use case 1: does OFI explain the price change in the same window?**
Straight-line (least-squares) fit of `dmid_w` on `ofi_sum`, for each symbol and
window size (1 s, 10 s, 1 min). This is the baseline.

**Use case 2: can we predict the direction of the next trade?**
The label is the inferred trade direction (buy or sell). Trades with a tie
(direction 0) are dropped.
- **Split:** for each symbol, the first 70% of trades in time order are the
  training set and the last 30% are the test set. Models are scored only on
  test trades whose previous trade also has a direction, so every model and
  baseline is judged on the same trades.
- **Baselines:** always guess the training majority; guess the same direction
  as the last trade; the Phase 2 rule (sign of the 1-second OFI, with the
  majority guess when OFI is 0).
- **Feature sets:**
  - A: previous trade direction only.
  - B: order flow only: `ofi_gap10`, `ofi_gap500`, `depth_imb`,
    `spread_before`. These stop at least 10 ms before the trade, so they
    cannot contain the trade's own book update.
  - C: A and B together.
- **Models:** logistic regression on standardized features (attempt 2) and
  histogram gradient boosting trees, 200 iterations, learning rate 0.05, max
  depth 4, seed 42 (attempt 3). Neither was tuned. The data is small (about
  21,600 trades with a direction), so scikit-learn is used instead of Spark
  MLlib, which was the Phase 1 plan.
- **Tracking:** all 30 runs (15 logistic, 15 tree) are logged in MLflow with
  their parameters, AUC, accuracy, balanced accuracy and test size.
- **Leakage check:** logistic regression on single OFI features, to test
  whether windows that end right at the trade contain the trade's own book
  update (Phase 2 hypothesis).

## Input
- `workspace.default.gold_ofi_windows` and `workspace.default.gold_trades`
  (stage 03)

## Output
- `workspace.default.model_uc1_ols`: fit per symbol and window
- `workspace.default.model_uc2_data`: trades with the train/test split
- `workspace.default.model_uc2_results`: comparison of baseline, logistic and
  tree models for every symbol and feature set
- 30 MLflow runs in the notebook's experiment

## How to run
1. Run stages 01 to 03 first.
2. Import `05_modeling.py` (Workspace, then Import) and attach serverless
   compute.
3. Run all cells from top to bottom. Cells reuse variables from earlier cells,
   so if one reports a missing name, re-run the cells above it.

## Results

### Use case 1: share of price change explained by OFI (r²)

| Symbol | 1 s | 10 s | 1 min |
|---|---|---|---|
| IWM | 0.388 | 0.545 | 0.473 |
| SPY | 0.138 | 0.187 | 0.151 |
| QQQ | 0.124 | 0.068 | 0.003 |
| EMB | 0.013 | 0.575 | 0.736 |
| VCSH | 0.001 | 0.000 | 0.471 |

At 1 s the slopes are 2.31 (SPY), 1.60 (QQQ) and 0.42 (IWM) cents per 1,000
shares of OFI, close to the Phase 2 Theil-Sen values (2.09, 1.49, 0.36).
A straight line fits SPY worse than its rank correlation (0.59 at 1 s)
suggests, because a few large moves bend the fit. Prices barely move in the
bond ETFs' 1-second windows, so there is little to fit, and the 1-minute
results rest on 388 windows.

### Use case 2: baselines on the test trades (accuracy)

| Symbol | Test trades | Always majority | Same as last trade | OFI sign |
|---|---|---|---|---|
| IWM | 1,646 | 0.587 | 0.798 | 0.504 |
| QQQ | 1,116 | 0.579 | 0.730 | 0.454 |
| SPY | 2,732 | 0.505 | 0.782 | 0.483 |
| EMB | 189 | 0.370 | 0.937 | 0.349 |
| VCSH | 54 | 0.574 | 1.000 | 0.481 |

### Use case 2: models (AUC / accuracy)

| Symbol | Features | Same as last trade (acc) | Logistic | Trees |
|---|---|---|---|---|
| IWM | A last trade | 0.798 | 0.792 / 0.798 | 0.792 / 0.798 |
| IWM | B order flow | 0.798 | 0.569 / 0.584 | 0.615 / 0.595 |
| IWM | C both | 0.798 | 0.829 / 0.791 | 0.824 / 0.792 |
| QQQ | A last trade | 0.730 | 0.722 / 0.730 | 0.722 / 0.730 |
| QQQ | B order flow | 0.730 | 0.519 / 0.575 | 0.611 / 0.608 |
| QQQ | C both | 0.730 | 0.736 / 0.728 | 0.748 / 0.697 |
| SPY | A last trade | 0.782 | 0.782 / 0.782 | 0.782 / 0.782 |
| SPY | B order flow | 0.782 | 0.469 / 0.490 | 0.565 / 0.538 |
| SPY | C both | 0.782 | 0.752 / 0.746 | 0.786 / 0.755 |

EMB (189 test trades) and VCSH (54) are too small to draw conclusions from.
Their results are in `model_uc2_results`.

### Leakage check: AUC of a single OFI feature

| Feature | SPY | QQQ | IWM |
|---|---|---|---|
| `ofi_1s` (ends at the trade) | 0.485 | 0.466 | 0.483 |
| `ofi_100ms` (ends at the trade) | 0.474 | 0.532 | 0.577 |
| `ofi_1ms` (ends at the trade) | 0.588 | 0.499 | 0.616 |
| `ofi_gap10` (stops 10 ms early) | 0.502 | 0.478 | 0.507 |
| `ofi_gap500` (stops 500 ms early) | 0.481 | 0.510 | 0.523 |

## What worked and what did not
- **Worked:** the previous trade's direction. It is right 73% to 80% of the
  time for SPY, QQQ and IWM, and no model beat it on accuracy. This is likely
  mechanical, since one large order often prints as several trades in a row
  on the same side.
- **Did not work:** the sign of OFI (a coin flip or worse, and inverted for
  SPY), and a straight-line model of OFI on its own (AUC near 0.5).
- **Small gain:** trees find a weak non-linear signal in order flow alone
  (AUC 0.57 to 0.62 for the three liquid ETFs). Adding order flow to the last
  trade raises AUC by up to about 0.04 but does not raise accuracy.
- **Leakage:** for SPY and IWM, a 1 ms window ending at the trade scores
  higher (AUC 0.59 and 0.62) than windows that stop 10 ms or more early
  (about 0.50), so short windows partly contain the trade's own book update.
  QQQ shows no clear jump.

## Limitations
- All data is one trading day (Sep 11, 2026), and the test set is the last 30%
  of that day, so results may not carry over to other days.
- With 1,100 to 2,700 test trades, differences of 1 to 2 points in accuracy
  are within noise.
- Models were not tuned, and the decision threshold is fixed at 0.5.