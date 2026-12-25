# Databricks notebook source
# Bounded replay of real historical invoice lines through Spark Structured Streaming.
from pyspark.sql import functions as F
dbutils.widgets.text("storage", "retaillens233807lake")
account = dbutils.widgets.get("storage")
root = f"abfss://lake@{account}.dfs.core.windows.net"
spark.conf.set(f"fs.azure.account.key.{account}.dfs.core.windows.net", dbutils.secrets.get("retaillens","storage-key"))
source = spark.read.format("delta").load(f"{root}/silver/sales")
replay = source.filter("month = '2011-11'").select("invoice","invoice_date","stock_code","quantity","line_sales")
schema = replay.schema
# Keep the replay files immutable across retries so the checkpoint can resume.
replay_path = f"{root}/stream/replay-2011-11"
try:
    names = {file.name for file in dbutils.fs.ls(replay_path)}
except Exception:
    names = set()
if "_SUCCESS" not in names:
    replay.repartition(4).write.mode("overwrite").json(replay_path)
events = spark.readStream.schema(schema).option("maxFilesPerTrigger",1).json(replay_path)
query = (events.writeStream.format("delta").outputMode("append")
         .option("checkpointLocation",f"{root}/stream/checkpoint-2011-11")
         .trigger(availableNow=True).start(f"{root}/stream/events-2011-11"))
query.awaitTermination()
stored = spark.read.format("delta").load(f"{root}/stream/events-2011-11")
assert stored.count() == replay.count(), "Replay count differs from source"
result = stored.groupBy(F.window("invoice_date","1 day")).agg(
    F.count("*").alias("lines"),F.sum("line_sales").alias("sales_gbp")).select(
    F.col("window.start").alias("day"),"lines","sales_gbp")
result.coalesce(1).write.mode("overwrite").parquet(f"{root}/gold/parquet/replay_daily")
print({"replayed_lines": stored.count(),"daily_windows":result.count()})
