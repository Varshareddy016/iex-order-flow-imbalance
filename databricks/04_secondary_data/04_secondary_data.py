# Databricks notebook source
from pyspark.sql import functions as F

# Table 1: what each symbol is
sym = spark.createDataFrame([
    ("SPY",  "SPDR S&P 500 ETF Trust",                              "equity", "US large-cap"),
    ("QQQ",  "Invesco QQQ Trust",                                    "equity", "US large-cap, tech-heavy (Nasdaq-100)"),
    ("IWM",  "iShares Russell 2000 ETF",                             "equity", "US small-cap"),
    ("EMB",  "iShares J.P. Morgan USD Emerging Markets Bond ETF",    "bond",   "emerging-market USD bonds"),
    ("VCSH", "Vanguard Short-Term Corporate Bond ETF",               "bond",   "US short-term corporate bonds"),
], "symbol string, name string, asset_class string, segment string")

# Table 2: scheduled events on the day (times are New York time, converted to UTC)
ev = (spark.createDataFrame([
    ("cpi_aug", "2026-09-11 08:30:00", "BLS",      "macro_release",    "US CPI release (August data)",    "https://www.bls.gov/schedule/news_release/cpi.htm"),
    ("open",    "2026-09-11 09:30:00", "exchange", "market_structure", "US equity regular session open",  None),
    ("close",   "2026-09-11 16:00:00", "exchange", "market_structure", "US equity regular session close", None),
], "event_id string, event_time_et string, source string, category string, name string, url string")
  .withColumn("event_ts", F.to_utc_timestamp(F.to_timestamp("event_time_et"), "America/New_York")))

# save both
spark.sql("DROP TABLE IF EXISTS workspace.default.ref_symbols")
spark.sql("DROP TABLE IF EXISTS workspace.default.ref_events")
sym.write.saveAsTable("workspace.default.ref_symbols")
ev.write.saveAsTable("workspace.default.ref_events")

# checks
spark.table("workspace.default.ref_events").select("event_id", "event_time_et", "event_ts").show(truncate=False)

joined = spark.table("workspace.default.gold_trades").join(spark.table("workspace.default.ref_symbols"), "symbol")
print(joined.count(), spark.table("workspace.default.gold_trades").count())

# COMMAND ----------

from pyspark.sql import functions as F

msgs = spark.table("workspace.default.silver_messages")
cpi = spark.table("workspace.default.ref_events").filter("event_id = 'cpi_aug'").select("event_ts")
is_trade = F.col("type") == "trade_report"

minute = (msgs
    .withColumn("minute_utc", F.date_trunc("minute", "timestamp"))
    .groupBy("symbol", "minute_utc")
    .agg(F.sum((~is_trade).cast("int")).alias("n_quotes"),
         F.sum(is_trade.cast("int")).alias("n_trades"),
         F.sum(F.when(is_trade, F.col("size")).otherwise(0)).alias("shares"))
    .crossJoin(cpi)
    .withColumn("minutes_from_cpi",
                ((F.unix_timestamp("minute_utc") - F.unix_timestamp("event_ts")) / 60).cast("int"))
    .withColumn("minute_et", F.from_utc_timestamp("minute_utc", "America/New_York"))
    .drop("event_ts"))

spark.sql("DROP TABLE IF EXISTS workspace.default.gold_event_minutes")
minute.write.saveAsTable("workspace.default.gold_event_minutes")

t = spark.table("workspace.default.gold_event_minutes")

# SPY around the release: minute -5 to +10
(t.filter("symbol = 'SPY' AND minutes_from_cpi BETWEEN -5 AND 10")
  .orderBy("minutes_from_cpi")
  .select("minutes_from_cpi", "minute_et", "n_quotes", "n_trades", "shares")
  .show(20, truncate=False))

# baseline: a normal pre-market minute for SPY (8:00 to 8:24 ET)
(t.filter("symbol = 'SPY' AND minutes_from_cpi BETWEEN -30 AND -6")
  .agg(F.round(F.avg("n_quotes"), 1).alias("avg_quotes"),
       F.round(F.avg("n_trades"), 1).alias("avg_trades"))
  .show())