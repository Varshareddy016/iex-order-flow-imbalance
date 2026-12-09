# Databricks notebook source
from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze = spark.table("workspace.default.bronze_deep_messages")

# a duplicate = identical to the previous row of the same symbol, in file order
w = Window.partitionBy("symbol").orderBy("src_file", "src_row")
cols = ["timestamp", "type", "side", "price", "size", "flags", "trade_id"]

same_as_prev = F.lit(True)
for c in cols:
    same_as_prev = same_as_prev & F.col(c).eqNullSafe(F.lag(c).over(w))

deduped = bronze.withColumn("is_dup", same_as_prev).filter(~F.col("is_dup")).drop("is_dup")
print(bronze.count() - deduped.count())

# COMMAND ----------

ny = F.from_utc_timestamp("timestamp", "America/New_York")
minute_of_day = F.hour(ny) * 60 + F.minute(ny)

silver = (deduped
    .withColumn("session",
        F.when(minute_of_day < 570, "pre")        # before 9:30
         .when(minute_of_day < 960, "regular")    # 9:30 to 16:00
         .otherwise("after"))
    .withColumn("usable_trade",
        (F.col("type") == "trade_report")
        & (F.col("session") == "regular")
        & (F.col("flags").bitwiseAND(0x60) == 0)))

silver.write.mode("overwrite").saveAsTable("workspace.default.silver_messages")

t = spark.table("workspace.default.silver_messages")
print(t.count())
print(t.filter("type = 'trade_report'").count())
print(t.filter("usable_trade").count())

# COMMAND ----------

import pandas as pd
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, DoubleType, LongType

out_schema = StructType([
    StructField("symbol", StringType()),
    StructField("timestamp", TimestampType()),
    StructField("bid_prices", DoubleType()),
    StructField("bid_sizes", DoubleType()),
    StructField("ask_prices", DoubleType()),
    StructField("ask_sizes", DoubleType()),
    StructField("state_idx", LongType()),
])

def rebuild_book(pdf: pd.DataFrame) -> pd.DataFrame:
    pdf = pdf.sort_values(["src_file", "src_row"])
    sym = pdf["symbol"].iloc[0]
    bids, asks = {}, {}
    ts_l, bp_l, bq_l, ap_l, aq_l = [], [], [], [], []
    for ts, side, price, size, flags in zip(
            pdf["timestamp"], pdf["side"], pdf["price"], pdf["size"], pdf["flags"]):
        book = bids if side == "B" else asks
        if size == 0:
            book.pop(price, None)
        else:
            book[price] = size
        if flags == 1:
            bp = max(bids) if bids else None
            ap = min(asks) if asks else None
            ts_l.append(ts)
            bp_l.append(bp)
            bq_l.append(bids[bp] if bp is not None else None)
            ap_l.append(ap)
            aq_l.append(asks[ap] if ap is not None else None)
    return pd.DataFrame({"symbol": sym, "timestamp": ts_l, "bid_prices": bp_l,
                         "bid_sizes": bq_l, "ask_prices": ap_l, "ask_sizes": aq_l,
                         "state_idx": range(len(ts_l))})

quotes = (spark.table("workspace.default.silver_messages")
          .filter("type = 'price_level_update'")
          .select("symbol", "timestamp", "side", "price", "size", "flags", "src_file", "src_row"))

book = quotes.groupBy("symbol").applyInPandas(rebuild_book, schema=out_schema)
book = (book.withColumn("bid_sizes", F.col("bid_sizes").cast("long"))
            .withColumn("ask_sizes", F.col("ask_sizes").cast("long")))

spark.sql("DROP TABLE IF EXISTS workspace.default.silver_book_raw")
book.write.mode("overwrite").saveAsTable("workspace.default.silver_book_raw")
print(spark.table("workspace.default.silver_book_raw").count())

# COMMAND ----------

b = spark.table("workspace.default.silver_book_raw")
w = Window.partitionBy("symbol").orderBy("state_idx")

bp, bq = F.col("bid_prices"), F.col("bid_sizes")
ap, aq = F.col("ask_prices"), F.col("ask_sizes")
bp0, bq0 = F.lag("bid_prices").over(w), F.lag("bid_sizes").over(w)
ap0, aq0 = F.lag("ask_prices").over(w), F.lag("ask_sizes").over(w)

bid_part = F.when(bp >= bp0, bq).otherwise(0) - F.when(bp <= bp0, bq0).otherwise(0)
ask_part = F.when(ap <= ap0, aq).otherwise(0) - F.when(ap >= ap0, aq0).otherwise(0)
valid = (bp.isNotNull() & bq.isNotNull() & ap.isNotNull() & aq.isNotNull()
         & bp0.isNotNull() & bq0.isNotNull() & ap0.isNotNull() & aq0.isNotNull())

ny = F.from_utc_timestamp("timestamp", "America/New_York")
minute_of_day = F.hour(ny) * 60 + F.minute(ny)

book_states = (b
    .withColumn("ofi", F.when(valid, bid_part - ask_part))
    .withColumn("mid", (bp + ap) / 2)
    .withColumn("spread", ap - bp)
    .withColumn("session", F.when(minute_of_day < 570, "pre")
                            .when(minute_of_day < 960, "regular")
                            .otherwise("after"))
    .withColumn("dmid", F.col("mid") - F.lag("mid").over(w)))

book_states.write.mode("overwrite").saveAsTable("workspace.default.silver_book_states")

spy = (spark.table("workspace.default.silver_book_states")
       .filter("symbol = 'SPY' AND session = 'regular'")
       .filter(minute_of_day < 15 * 60 + 59)
       .filter("ofi IS NOT NULL"))
n = spy.count()
print(n)
print(spy.filter("ofi = 0").count() / n)