# Databricks notebook source
df = spark.read.parquet("/Volumes/workspace/default/iex/bronze_20260911/")
print(df.count())
df.printSchema()

# COMMAND ----------

from pyspark.sql import functions as F

df = (spark.read.parquet("/Volumes/workspace/default/iex/bronze_20260911/")
      .select("*",
              F.col("_metadata.file_name").alias("src_file"),
              F.col("_metadata.row_index").alias("src_row")))

df.filter("src_file = 'part_0000.parquet'").orderBy("src_row").show(5)

# COMMAND ----------


df.write.mode("overwrite").saveAsTable("workspace.default.bronze_deep_messages")
print(spark.table("workspace.default.bronze_deep_messages").count())