# Databricks notebook source
tables = ["model_uc1_ols", "model_uc2_results", "ref_symbols",
          "gold_event_minutes", "ref_events"]

for t in tables:
    df = spark.table(f"workspace.default.{t}")
    print(f"--- {t}: {df.count()} rows")
    df.printSchema()

display(spark.table("workspace.default.model_uc1_ols").limit(6))
display(spark.table("workspace.default.model_uc2_results").limit(6))

# COMMAND ----------

from pyspark.sql import functions as F

# ---- Use case 1: how much does order flow move the price? ----
ols = spark.table("workspace.default.model_uc1_ols")
ref = spark.table("workspace.default.ref_symbols")

trades = (spark.table("workspace.default.gold_trades")
          .groupBy("symbol").agg(F.count("*").alias("n_usable_trades")))

# r2 for each window, one row per symbol
wide = (ols.groupBy("symbol")
        .pivot("window", ["1s", "10s", "1m"])
        .agg(F.first("r2"))
        .withColumnRenamed("1s", "r2_1s")
        .withColumnRenamed("10s", "r2_10s")
        .withColumnRenamed("1m", "r2_1m"))

# window with the highest r2
wide = (wide
        .withColumn("best_r2", F.greatest("r2_1s", "r2_10s", "r2_1m"))
        .withColumn("best_window",
                    F.when(F.col("best_r2") == F.col("r2_1s"), "1s")
                     .when(F.col("best_r2") == F.col("r2_10s"), "10s")
                     .otherwise("1m")))

# price impact at 1 second
impact = (ols.filter(F.col("window") == "1s")
          .select("symbol",
                  F.col("n").alias("n_windows_1s"),
                  F.col("cents_per_1000_shares").alias("cents_per_1000_sh_1s")))

uc1 = (wide.join(impact, "symbol")
           .join(trades, "symbol")
           .join(ref.select("symbol", "asset_class", "segment"), "symbol"))

uc1 = (uc1
  .withColumn("share_explained",
      F.when(F.col("r2_1s") >= 0.30, "large")
       .when(F.col("r2_1s") >= 0.10, "moderate")
       .otherwise("small"))
    .withColumn("finding", F.concat(
      F.lit("Order flow explains a "), F.col("share_explained"),
      F.lit(" share of 1-second price changes (r2 "),
      F.round("r2_1s", 3).cast("string"), F.lit(")."),
      F.when(F.col("share_explained") != "small",
             F.concat(F.lit(" Estimated impact: "),
                      F.round("cents_per_1000_sh_1s", 2).cast("string"),
                      F.lit(" cents per 1000 shares.")))
       .otherwise(F.lit("")),
      F.when(F.col("best_window") != "1s",
             F.concat(F.lit(" The fit is highest over "), F.col("best_window"),
                      F.lit(" windows (r2 "),
                      F.round("best_r2", 3).cast("string"), F.lit(").")))
       .otherwise(F.lit("")),
        F.when(F.col("n_usable_trades") < 2000,
             F.lit(" Fewer than 2000 usable trades (about 5 per minute), so treat as indicative only."))
       .otherwise(F.lit("")))))

uc1 = uc1.select("symbol", "asset_class", "segment", "n_usable_trades",
                 "n_windows_1s", "r2_1s", "r2_10s", "r2_1m", "best_window",
                 "cents_per_1000_sh_1s", "share_explained", "finding"
                ).orderBy(F.col("r2_1s").desc())

(uc1.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.default.uc1_summary"))

display(spark.table("workspace.default.uc1_summary"))

# COMMAND ----------

from pyspark.sql import functions as F

# ---- Use case 2: can we call the direction of the next trade? ----
res = spark.table("workspace.default.model_uc2_results")
ref = spark.table("workspace.default.ref_symbols")

# for each feature set, keep the better of the two models
res = (res
       .withColumn("auc", F.greatest("auc_lr", "auc_gb"))
       .withColumn("acc", F.greatest("acc_lr", "acc_gb")))

wide = (res.groupBy("symbol")
        .agg(F.max("n_test").alias("n_test"),
             F.max("base_last").alias("acc_last_trade_rule"),
             F.max(F.when(F.col("features") == "A_last_trade", F.col("auc"))).alias("auc_last_trade_only"),
             F.max(F.when(F.col("features") == "B_order_flow", F.col("auc"))).alias("auc_order_flow_only"),
             F.max(F.when(F.col("features") == "C_both", F.col("auc"))).alias("auc_both"),
             F.max(F.when(F.col("features") == "C_both", F.col("acc"))).alias("acc_with_order_flow")))

# same rule as stage 06: fewer than 300 test trades -> insufficient;
# AUC gain of 0.02 or more (or order flow alone at 0.6 or more) -> weak; else none
uc2 = (wide.join(ref.select("symbol", "asset_class"), "symbol")
       .withColumn("auc_gain", F.col("auc_both") - F.col("auc_last_trade_only"))
       .withColumn("acc_gain", F.col("acc_with_order_flow") - F.col("acc_last_trade_rule"))
       .withColumn("evidence",
                   F.when(F.col("n_test") < 300, "insufficient")
                    .when((F.col("auc_gain") >= 0.02) | (F.col("auc_order_flow_only") >= 0.6), "weak")
                    .otherwise("none")))

def num(name):
    return F.coalesce(F.round(F.col(name), 3).cast("string"), F.lit("n/a"))

uc2 = (uc2
       .withColumn("evidence_text",
                   F.when(F.col("evidence") == "insufficient",
                          F.lit("Too few test trades to draw a conclusion."))
                    .when(F.col("evidence") == "weak",
                          F.lit("Weak evidence: order flow adds a little ranking signal (AUC); see the accuracy change above."))
                    .otherwise(F.lit("No evidence that order flow adds anything beyond the last trade.")))
       .withColumn("finding", F.concat(
           F.lit("Calling the next trade the same as the last one is right for "),
           num("acc_last_trade_rule"),
           F.lit(" of "), F.col("n_test").cast("string"),
           F.lit(" test trades. Adding order flow changes accuracy by "),
           num("acc_gain"),
           F.lit(" and AUC by "), num("auc_gain"),
           F.lit(". "), F.col("evidence_text"))))

uc2 = uc2.select("symbol", "asset_class", "n_test", "acc_last_trade_rule",
                 "acc_with_order_flow", "acc_gain", "auc_last_trade_only",
                 "auc_order_flow_only", "auc_both", "auc_gain",
                 "evidence", "finding").orderBy(F.col("n_test").desc())

(uc2.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.default.uc2_summary"))

display(spark.table("workspace.default.uc2_summary"))

# check: the ratings should be the same as in stage 06
chk = (spark.table("workspace.default.uc2_summary").select("symbol", "evidence")
       .join(spark.table("workspace.default.ai_symbol_briefs").select("symbol", "rule_evidence"), "symbol")
       .filter(F.col("evidence") != F.col("rule_evidence")))
print("symbols where stage 07 and stage 06 ratings differ:", chk.count())

# COMMAND ----------

from pyspark.sql import functions as F

# ---- Use case 3: does the CPI release show up in the market data? ----
ev = spark.table("workspace.default.gold_event_minutes")
ref = spark.table("workspace.default.ref_symbols")

m = F.col("minutes_from_cpi")
before = (m >= -30) & (m <= -6)    # the 25 minutes before the release
release = (m >= 0) & (m <= 4)      # the first 5 minutes from 8:30 AM ET
early = (m >= 0) & (m <= 29)       # the half hour after the release

agg = (ev.groupBy("symbol")
       .agg((F.sum(F.when(before, F.col("n_quotes")).otherwise(0)) / 25).alias("quotes_per_min_before"),
            (F.sum(F.when(release, F.col("n_quotes")).otherwise(0)) / 5).alias("quotes_per_min_release"),
            (F.sum(F.when(before, F.col("n_trades")).otherwise(0)) / 25).alias("trades_per_min_before"),
            (F.sum(F.when(release, F.col("n_trades")).otherwise(0)) / 5).alias("trades_per_min_release")))

# busiest minute in the half hour after the release
peak = (ev.filter(early)
        .groupBy("symbol")
        .agg(F.max(F.struct("n_quotes", "minutes_from_cpi")).alias("p"))
        .select("symbol",
                F.col("p.n_quotes").alias("peak_quotes"),
                F.col("p.minutes_from_cpi").alias("peak_minute")))

uc3 = (agg.join(peak, "symbol")
       .join(ref.select("symbol", "asset_class", "segment"), "symbol")
       .withColumn("multiple",
                   F.when(F.col("quotes_per_min_before") >= 1,
                          F.col("quotes_per_min_release") / F.col("quotes_per_min_before")))
       .withColumn("reaction",
                   F.when(F.col("quotes_per_min_release") < 1, "none visible")
                    .when(F.col("multiple") >= 3, "clear jump")
                    .when(F.col("quotes_per_min_before") < 1, "jump from near zero")
                    .otherwise("small")))

def num(name, d=1):
    return F.coalesce(F.round(F.col(name), d).cast("string"), F.lit("n/a"))

uc3 = (uc3
       .withColumn("finding", F.concat(
           F.lit("Quote updates per minute went from "), num("quotes_per_min_before"),
           F.lit(" (25 minutes before 8:30 AM ET) to "), num("quotes_per_min_release"),
           F.lit(" (first 5 minutes after). Reaction: "), F.col("reaction"), F.lit(". "),
           F.when(F.col("reaction") == "none visible", F.lit(""))
            .otherwise(F.concat(F.lit("Busiest minute was minute "),
                                F.col("peak_minute").cast("string"),
                                F.lit(" after the release, with "),
                                F.col("peak_quotes").cast("string"),
                                F.lit(" quote updates. "))),
           F.lit("One day and one release: this coincides with the CPI release but does not show it caused the move."))))

uc3 = uc3.select("symbol", "asset_class", "segment",
                 "quotes_per_min_before", "quotes_per_min_release", "multiple",
                 "trades_per_min_before", "trades_per_min_release",
                 "peak_minute", "peak_quotes", "reaction", "finding")

(uc3.write.mode("overwrite").option("overwriteSchema", "true")
    .saveAsTable("workspace.default.uc3_summary"))

display(spark.table("workspace.default.uc3_summary").orderBy("symbol"))

# COMMAND ----------

from pyspark.sql import functions as F

# regular session check: 10:00 to 10:20 AM ET = 14:00 to 14:20 UTC
m = (spark.table("workspace.default.silver_messages")
     .filter((F.col("timestamp") >= F.lit("2026-09-11 14:00:00").cast("timestamp")) &
             (F.col("timestamp") <  F.lit("2026-09-11 14:20:00").cast("timestamp")))
     .withColumn("minute_utc", F.date_trunc("minute", "timestamp")))

counts = (m.groupBy("minute_utc")
            .pivot("symbol", ["SPY", "QQQ", "IWM", "EMB", "VCSH"])
            .count()
            .na.fill(0))

files = (m.groupBy("minute_utc")
           .agg(F.count("*").alias("all_messages"),
                F.concat_ws(", ", F.sort_array(F.collect_set("src_file"))).alias("src_files")))

display(counts.join(files, "minute_utc").orderBy("minute_utc"))