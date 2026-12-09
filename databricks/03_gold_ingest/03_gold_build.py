# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

states = spark.table("workspace.default.silver_book_states").filter("session = 'regular'")

def make_windows(every, label):
    w = (states.groupBy("symbol", F.window("timestamp", every).alias("win"))
         .agg(F.coalesce(F.sum("ofi"), F.lit(0)).alias("ofi_sum"),
              F.max_by("mid", "state_idx").alias("mid_end"))
         .select("symbol", F.col("win.start").alias("win_start"), "ofi_sum", "mid_end"))
    ws = Window.partitionBy("symbol").orderBy("win_start")
    ny = F.from_utc_timestamp("win_start", "America/New_York")
    return (w.withColumn("dmid_w", F.col("mid_end") - F.lag("mid_end").over(ws))
             .filter("dmid_w IS NOT NULL")
             .filter(F.hour(ny) * 60 + F.minute(ny) < 15 * 60 + 59)   # drop 15:59 onward
             .withColumn("window", F.lit(label)))

gold_windows = (make_windows("1 second", "1s")
                .unionByName(make_windows("10 seconds", "10s"))
                .unionByName(make_windows("1 minute", "1m")))

spark.sql("DROP TABLE IF EXISTS workspace.default.gold_ofi_windows")
gold_windows.write.mode("overwrite").saveAsTable("workspace.default.gold_ofi_windows")

(spark.table("workspace.default.gold_ofi_windows")
      .groupBy("symbol", "window").count().orderBy("symbol", "window").show(15))

# COMMAND ----------

# 1. the usable trades, saved first so every trade keeps a stable key
(spark.table("workspace.default.silver_messages")
      .filter("usable_trade")
      .select("symbol", F.col("timestamp").alias("trade_ts"), "price", "size", "trade_id")
      .withColumn("trade_key", F.monotonically_increasing_id())
      .write.mode("overwrite").option("overwriteSchema", "true")
      .saveAsTable("workspace.default.gold_trades_base"))
trades = spark.table("workspace.default.gold_trades_base")

# 2. running OFI total per symbol, in book-state order
states = spark.table("workspace.default.silver_book_states")
wc = Window.partitionBy("symbol").orderBy("state_idx").rowsBetween(Window.unboundedPreceding, Window.currentRow)
st = (states
      .withColumn("cum_ofi", F.sum(F.coalesce("ofi", F.lit(0))).over(wc))
      .select("symbol", F.col("timestamp").alias("ts"), F.lit(1).alias("prio"), "state_idx",
              "cum_ofi", "mid", "spread", "bid_sizes", "ask_sizes"))

# 3. "look-up" rows: for each trade, ask what the book looked like at several moments
#    strict = last state strictly before the trade; mN = last state at or before (trade - N ms)
offsets = [("strict", 0, 0), ("m1", 1, 2), ("m10", 10, 2), ("m100", 100, 2), ("m500", 500, 2), ("m1000", 1000, 2)]
probes = None
for name, ms, prio in offsets:
    p = (trades.withColumn("probe", F.lit(name))
               .withColumn("ts", F.col("trade_ts") - F.expr(f"INTERVAL {ms} MILLISECOND"))
               .withColumn("prio", F.lit(prio))
               .withColumn("state_idx", F.lit(-1).cast("long")))
    probes = p if probes is None else probes.unionByName(p)

# 4. put states and look-ups on one timeline and carry the latest state forward
allrows = st.unionByName(probes, allowMissingColumns=True)
wl = Window.partitionBy("symbol").orderBy("ts", "prio", "state_idx").rowsBetween(Window.unboundedPreceding, Window.currentRow)
filled = allrows.withColumn(
    "s", F.last(F.when(F.col("prio") == 1,
                       F.struct("cum_ofi", "mid", "spread", "bid_sizes", "ask_sizes")),
                ignorenulls=True).over(wl))
pr = (filled.filter("probe IS NOT NULL")
            .select("trade_key", "symbol", "trade_ts", "price", "size", "trade_id", "probe", "s.*"))

# 5. one row per trade
def at(name, col):
    return F.max(F.when(F.col("probe") == name, F.col(col)))

g = pr.groupBy("trade_key").agg(
    F.first("symbol").alias("symbol"), F.first("trade_ts").alias("trade_ts"),
    F.first("price").alias("price"), F.first("size").alias("size"),
    at("strict", "cum_ofi").alias("cum_end"), at("strict", "mid").alias("mid_before"),
    at("strict", "spread").alias("spread_before"),
    at("strict", "bid_sizes").alias("bid_size_before"), at("strict", "ask_sizes").alias("ask_size_before"),
    at("m1", "cum_ofi").alias("cum_m1"), at("m10", "cum_ofi").alias("cum_m10"),
    at("m100", "cum_ofi").alias("cum_m100"), at("m500", "cum_ofi").alias("cum_m500"),
    at("m1000", "cum_ofi").alias("cum_m1000"))

wt = Window.partitionBy("symbol").orderBy("trade_ts")
gold_trades = (g
    .withColumn("dir", F.signum(F.round(F.col("price") - F.col("mid_before"), 4)))
    .withColumn("ofi_1s", F.col("cum_end") - F.col("cum_m1000"))
    .withColumn("ofi_100ms", F.col("cum_end") - F.col("cum_m100"))
    .withColumn("ofi_10ms", F.col("cum_end") - F.col("cum_m10"))
    .withColumn("ofi_1ms", F.col("cum_end") - F.col("cum_m1"))
    .withColumn("ofi_gap10", F.col("cum_m10") - F.col("cum_m1000"))
    .withColumn("ofi_gap100", F.col("cum_m100") - F.col("cum_m1000"))
    .withColumn("ofi_gap500", F.col("cum_m500") - F.col("cum_m1000"))
    .withColumn("depth_imb", (F.col("bid_size_before") - F.col("ask_size_before"))
                              / (F.col("bid_size_before") + F.col("ask_size_before")))
    .withColumn("prev_dir", F.lag("dir").over(wt))
    .filter("dir IS NOT NULL AND ofi_1s IS NOT NULL")
    .drop("cum_m1", "cum_m10", "cum_m100", "cum_m500", "cum_m1000", "cum_end"))

spark.sql("DROP TABLE IF EXISTS workspace.default.gold_trades")
gold_trades.write.mode("overwrite").saveAsTable("workspace.default.gold_trades")

# check: reproduce the Phase 2 hit-rate table
t = spark.table("workspace.default.gold_trades")
(t.filter("dir != 0").groupBy("symbol")
  .agg(F.count("*").alias("n_classified"),
       F.round(F.avg(F.when(F.col("ofi_1s") != 0, (F.signum("ofi_1s") == F.col("dir")).cast("int"))), 3).alias("hit_rate"),
       F.count(F.when(F.col("ofi_1s") != 0, 1)).alias("n_scored"))
  .orderBy("symbol").show())

# COMMAND ----------

