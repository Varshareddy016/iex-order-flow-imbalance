# 06 ai_query

## What this stage does

Uses `ai_query()` to turn the project's computed results into a short written
briefing for each symbol, with an evidence rating, and then checks the model's
output automatically. The briefings feed the dashboard and results story
(stage 08).

1. **Facts table (`ai_symbol_facts`):** one row per symbol, collecting:
   - What the symbol is (secondary data, `ref_symbols`).
   - Trade counts (`gold_trades`).
   - Use case 1 results: r² for 1-second, 10-second and 1-minute windows
     (`model_uc1_ols`).
   - Use case 2 results: the accuracy of "same as last trade", the test
     size, and the best AUC for each feature set (`model_uc2_results`).
   - The CPI reaction: quote updates per minute in the 25 minutes before
     8:30 AM ET and in the 5 minutes after, from the event data
     (`gold_event_minutes`). Minutes with no messages count as 0, and the
     multiple is only computed when there was at least 1 update per minute
     before the release.

2. **Prompt:** a template that gives the model the facts and three rules:
   use only the facts, copy numbers exactly, and say activity "coincided
   with" the release instead of claiming it caused anything. It asks for
   three lines: `EVIDENCE` (`none`, `weak` or `insufficient`), `BRIEF` and
   `CAVEAT`.

3. **Model call:** `ai_query('system.ai.gpt-oss-120b', prompt)`, a
   Databricks-hosted model, once per symbol (5 calls).

4. **Checks on the output**, saved with the briefings:
   - `agree`: the model's evidence rating against a rule we wrote.
     Insufficient if there are fewer than 300 test trades. Weak if using both
     feature sets gives an AUC at least 0.02 higher than the last trade
     alone, or order flow alone has an AUC of at least 0.60. Otherwise none.
   - `numbers_ok`: every number in the briefing and caveat must also appear
     in the prompt. Anything else is listed in `unsupported_numbers`.

## Input

- `ref_symbols`
- `gold_trades`
- `model_uc1_ols`
- `model_uc2_results`
- `gold_event_minutes`

These tables come from stages 03 to 05.

## Output

- `workspace.default.ai_symbol_facts`
- `workspace.default.ai_symbol_briefs`: the facts, the exact prompt,
  `raw_response`, the parsed fields, and the two checks.

## How to run

1. Run stages 01 to 05 first.
2. Import `06_ai_query.py` into Databricks using **Workspace → Import** and
   attach serverless compute.
3. Run all cells from top to bottom. The model call is made when the
   briefings table is written, so run that cell once. Model output can
   differ a little from run to run.

## Results

Evidence ratings: the model matched the rule for all 5 symbols.

| Symbol | Rating | Reason |
|---|---|---|
| SPY | none | Little added AUC beyond the last trade (0.786 vs 0.782) |
| IWM | weak | Small AUC gain (0.829 vs 0.792) |
| QQQ | weak | Small AUC gain (0.748 vs 0.722) |
| EMB | insufficient | 189 test trades |
| VCSH | insufficient | 54 test trades |

Example briefing for SPY:

> Order-flow imbalance explains only a small share of price change, with r2
> of 0.138 for 1-second windows, 0.187 for 10-second windows and 0.151 for
> 1-minute windows. Predicting the next trade using only the last trade
> yields an AUC of 0.782, adding order flow raises AUC to 0.786, while order
> flow alone gives 0.565, indicating little added value beyond the last
> trade. Quote updates per minute rose from 305.0 before the CPI release to
> 1645.6 in the five minutes after, a 5.4 multiple, coinciding with the
> release.

## What we learned about using the model

- **The first prompt failed the number check for 3 of 5 symbols.** The model
  turned 0.73 into "73%", wrote "13.8 %" and "1,645.6", and wrote that the
  CPI release "caused" SPY's jump in quote updates, which one day of data
  cannot show.

- **A stricter prompt fixed it.** Telling the model to copy numbers exactly
  (no percentages or commas) and to say "coincided with" gave 5 of 5 passing
  the number check, with the same ratings.

- **The checks only cover so much.** The number check finds invented or
  reformatted numbers, not wrong interpretations. The wording can still run
  ahead of the evidence: for IWM and QQQ the briefing says adding order flow
  improves prediction, which is true for AUC but not for accuracy, and the
  caveats are generic. The briefings should be read by a person before use.

- **Small samples:** the EMB and VCSH briefings rest on 189 and 54 test
  trades and should not be read as findings.
