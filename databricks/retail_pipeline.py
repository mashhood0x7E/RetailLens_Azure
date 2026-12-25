# Databricks notebook source
import json
from pyspark.sql import functions as F, types as T
from pyspark.ml import Pipeline
from pyspark.ml.feature import VectorAssembler, StandardScaler
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator

dbutils.widgets.text("storage", "retaillens233807lake")
account = dbutils.widgets.get("storage")
root = f"abfss://lake@{account}.dfs.core.windows.net"
spark.conf.set(f"fs.azure.account.key.{account}.dfs.core.windows.net",
               dbutils.secrets.get("retaillens", "storage-key"))
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "8")

raw = spark.read.option("header", True).option("multiLine", True).csv(f"{root}/bronze/transactions.csv")
raw = raw.cache()
raw_count = raw.count()
assert raw_count == 1067371, f"Unexpected input count {raw_count}"
columns = ["invoice", "stock_code", "description", "quantity", "invoice_date", "unit_price", "customer_id", "country"]
clean = raw.select(*[F.trim(F.col(c)).alias(c) for c in columns])
clean = (clean.withColumn("invoice", F.upper("invoice"))
         .withColumn("stock_code", F.upper("stock_code"))
         .withColumn("quantity", F.expr("try_cast(quantity as int)"))
         .withColumn("unit_price", F.expr("try_cast(unit_price as decimal(14,4))"))
         .withColumn("invoice_date", F.expr("try_cast(invoice_date as timestamp)"))
         .withColumn("customer_id", F.regexp_replace("customer_id", r"\.0$", ""))
         .withColumn("customer_id", F.when(F.col("customer_id").rlike(r"^\d+$"), F.col("customer_id"))))
clean = clean.withColumn("status",
    F.when(F.col("invoice").startswith("C"), "cancellation")
    .when(F.col("invoice").isNull() | F.col("stock_code").isNull() |
          F.col("invoice_date").isNull() | F.col("quantity").isNull() |
          F.col("unit_price").isNull() | (F.col("quantity") <= 0) |
          (F.col("unit_price") <= 0), "invalid")
    .when(~F.col("stock_code").rlike(r"^\d{5}[A-Z]*$"), "non_merchandise")
    .otherwise("sale"))
unique = clean.dropDuplicates().cache()
status = {r.status: r["count"] for r in unique.groupBy("status").count().collect()}
sales = (unique.filter("status = 'sale'").drop("status")
         .withColumn("line_sales", (F.col("quantity") * F.col("unit_price")).cast("decimal(24,4)"))
         .withColumn("month", F.date_format("invoice_date", "yyyy-MM"))).cache()
invoices = sales.groupBy("invoice").agg(
    F.min("invoice_date").alias("invoice_date"),
    F.when(F.countDistinct("customer_id") == 1, F.max("customer_id")).alias("customer_id"),
    F.sort_array(F.collect_set("stock_code")).alias("items"),
    F.sum("line_sales").alias("invoice_sales"),
    F.sum("quantity").alias("units")).cache()
sales.write.format("delta").mode("overwrite").save(f"{root}/silver/sales")
invoices.write.format("delta").mode("overwrite").save(f"{root}/silver/invoices")

products = sales.groupBy("stock_code").agg(F.max("description").alias("description"),
    F.sum("quantity").alias("units"), F.sum("line_sales").alias("sales_gbp"))
monthly = sales.groupBy("month").agg(F.countDistinct("invoice").alias("invoices"),
    F.sum("line_sales").alias("sales_gbp"))
country = sales.groupBy("country").agg(F.countDistinct("invoice").alias("invoices"),
    F.countDistinct("customer_id").alias("known_customers"), F.sum("line_sales").alias("sales_gbp"))
quality = spark.createDataFrame([(raw_count, raw_count-sum(status.values()), status["sale"],
    invoices.count(), sales.filter("customer_id IS NULL").count())],
    ["raw_lines", "duplicates", "sales_lines", "invoices", "missing_customer_lines"])
status_df = spark.createDataFrame(list(status.items()), ["status", "lines"])

# Temporal retention model: labels are strictly future purchases.
dated = invoices.filter("customer_id IS NOT NULL").withColumn("day", F.to_date("invoice_date"))
cohorts = spark.createDataFrame([(s,) for s in ["2010-06-01","2010-09-01","2010-12-01","2011-03-01","2011-06-01","2011-09-01"]], ["cutoff"]).withColumn("cutoff", F.to_date("cutoff"))
observations = dated.crossJoin(F.broadcast(cohorts))
history = observations.filter("day >= date_sub(cutoff,180) AND day < cutoff").groupBy("cutoff","customer_id").agg(
    F.datediff(F.col("cutoff"),F.max("day")).alias("recency"),F.count("*").alias("frequency"),
    F.sum("invoice_sales").cast("double").alias("spend"))
labels = observations.filter("day >= cutoff AND day < date_add(cutoff,60)").select("cutoff","customer_id").distinct().withColumn("label", F.lit(1.0))
features = (history.join(labels,["cutoff","customer_id"],"left").fillna(0.0,["label"])
    .withColumn("log_frequency",F.log1p("frequency")).withColumn("log_spend",F.log1p("spend"))).cache()
train = features.filter("cutoff < '2011-09-01'")
test = features.filter("cutoff = '2011-09-01'")
model = Pipeline(stages=[VectorAssembler(inputCols=["recency","log_frequency","log_spend"],outputCol="raw_features"),
    StandardScaler(inputCol="raw_features",outputCol="features",withMean=True),
    LogisticRegression(maxIter=35,regParam=0.05)]).fit(train)
pred = model.transform(test).cache()
metrics = pred.agg(F.count("*").alias("test_customers"),F.avg("label").alias("repeat_rate"),
    F.avg((F.col("label")==F.col("prediction")).cast("double")).alias("accuracy"))
auc = BinaryClassificationEvaluator(metricName="areaUnderROC").evaluate(pred)
metrics = metrics.withColumn("roc_auc", F.lit(auc))
model.write().overwrite().save(f"{root}/models/retention")
segments = test.withColumn("segment",F.when(F.col("frequency") >= 5,"Frequent")
    .when(F.col("recency") <= 60,"Recent").otherwise("Dormant")).groupBy("segment").agg(
    F.count("*").alias("customers"),F.avg("label").alias("repeat_rate"),F.avg("spend").alias("avg_spend"))
for name,frame in {"products":products,"monthly":monthly,"countries":country,"quality":quality,
                   "row_status":status_df,"retention_metrics":metrics,"customer_segments":segments}.items():
    frame.write.format("delta").mode("overwrite").save(f"{root}/gold/delta/{name}")
    frame.coalesce(1).write.mode("overwrite").parquet(f"{root}/gold/parquet/{name}")
quality.show()
metrics.show()
dbutils.notebook.exit(json.dumps({"raw":raw_count,"sale":status["sale"],"invoices":invoices.count(),"roc_auc":auc}))
