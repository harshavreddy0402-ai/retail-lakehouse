# Databricks notebook source
# Import the repository into a Databricks Git folder and attach compatible compute.
# Run after placing the sample JSONL files into a volume, .
from pipeline import run_pipeline

# COMMAND ----------

dbutils.widgets.text("input_path", "/Volumes/main/default/retail/raw")
dbutils.widgets.text("output_path", "/Volumes/main/default/retail/lakehouse")
input_path = dbutils.widgets.get("input_path")
output_path = dbutils.widgets.get("output_path")
metrics = run_pipeline(spark, input_path, output_path, "delta")
display(spark.createDataFrame([metrics]))

# COMMAND ----------

display(spark.read.format("delta").load(f"{output_path}/gold/daily_sales").orderBy("order_date", "region"))
display(spark.read.format("delta").load(f"{output_path}/silver/quarantine"))
