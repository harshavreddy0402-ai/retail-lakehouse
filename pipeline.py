"""Replay-safe retail ETL, using Spark SQL and Delta Lake (default)."""
import argparse
import json

from pyspark.sql import SparkSession, Window, functions as F, types as T

FIELDS = (
    "order_line_id", "order_id", "customer_id", "product_id", "region",
    "quantity", "unit_price", "status", "ordered_at", "updated_at",
)
SCHEMA = T.StructType(
    [T.StructField(name, T.StringType()) for name in FIELDS]
    + [T.StructField("_corrupt_record", T.StringType())]
)
DATE_FORMAT = "yyyy-MM-dd'T'HH:mm:ssXXX"
GOLD_SQL = """
SELECT
    CAST(ordered_at AS DATE) AS order_date,
    region,
    COUNT(*) AS order_lines,
    COUNT(DISTINCT order_id) AS orders,
    COUNT_IF(status = 'COMPLETED') AS completed_lines,
    COUNT_IF(status = 'CANCELLED') AS cancelled_lines,
    COUNT_IF(status = 'RETURNED') AS returned_lines,
    SUM(CASE WHEN status = 'COMPLETED' THEN quantity ELSE 0 END) AS units_sold,
    CAST(SUM(CASE WHEN status = 'COMPLETED'
                  THEN quantity * unit_price ELSE 0 END) AS DECIMAL(24,2)) AS sales_amount
FROM silver_orders
GROUP BY CAST(ordered_at AS DATE), region
"""


def build_session(storage_format="delta"):
    builder = (
        SparkSession.builder.appName("RetailLakehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
    )
    if storage_format == "delta":
        from delta import configure_spark_with_delta_pip
        builder = (
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        )
        builder = configure_spark_with_delta_pip(builder)
    return builder.getOrCreate()


def bronze_orders(spark, input_path):
    return (
        spark.read.option("recursiveFileLookup", "true")
        .option("pathGlobFilter", "*.jsonl").text(input_path)
        .select(F.col("value").alias("raw_json"), F.col("_metadata.file_path").alias("source_file"))
        .withColumn("record_hash", F.sha2("raw_json", 256))
    )


def validated_orders(bronze):
    parsed = bronze.withColumn(
        "parsed", F.from_json("raw_json", SCHEMA, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": "_corrupt_record"})
    ).select("*", "parsed.*").drop("parsed")
    for field in FIELDS:
        parsed = parsed.withColumn(field, F.trim(F.col(field)))
    parsed = (
        parsed.withColumn("region", F.upper("region"))
        .withColumn("status", F.upper("status"))
        .withColumn("quantity_value", F.expr("try_cast(quantity AS INT)"))
        .withColumn("price_value", F.expr("try_cast(unit_price AS DECIMAL(12,2))"))
        .withColumn("ordered_ts", F.try_to_timestamp("ordered_at", F.lit(DATE_FORMAT)))
        .withColumn("updated_ts", F.try_to_timestamp("updated_at", F.lit(DATE_FORMAT)))
    )
    missing_key = F.lit(False)
    for name in ("order_line_id", "order_id", "customer_id", "product_id"):
        missing_key = missing_key | F.col(name).isNull() | (F.col(name) == "")
    errors = [
        F.when(F.col("_corrupt_record").isNotNull() | F.col("raw_json").isNull(), "MALFORMED_JSON"),
        F.when(missing_key, "MISSING_IDENTIFIER"),
        F.when(F.col("region").isNull() | ~F.col("region").rlike("^[A-Z]{2}$"), "INVALID_REGION"),
        F.when(F.col("quantity_value").isNull() | (F.col("quantity_value") <= 0) |
               ~F.col("quantity").rlike("^[0-9]+$"), "INVALID_QUANTITY"),
        F.when(F.col("price_value").isNull() | (F.col("price_value") < 0) |
               ~F.col("unit_price").rlike(r"^[0-9]+(\.[0-9]{1,2})?$"), "INVALID_PRICE"),
        F.when(F.col("status").isNull() | ~F.col("status").isin("COMPLETED", "CANCELLED", "RETURNED"), "INVALID_STATUS"),
        F.when(F.col("ordered_ts").isNull() | F.col("updated_ts").isNull() |
               (F.col("updated_ts") < F.col("ordered_ts")), "INVALID_TIMESTAMP"),
    ]
    return parsed.withColumn("errors", F.filter(F.array(*errors), lambda x: x.isNotNull()))


def silver_orders(validated):
    # Latest valid event wins. Stable hash resolves conflicting equal timestamps.
    window = Window.partitionBy("order_line_id").orderBy(
        F.col("updated_ts").desc(), F.col("record_hash").desc(),
        F.col("source_file").asc()
    )
    return (
        validated.filter(F.size("errors") == 0)
        .withColumn("rank", F.row_number().over(window)).filter(F.col("rank") == 1)
        .select("order_line_id", "order_id", "customer_id", "product_id", "region",
                F.col("quantity_value").alias("quantity"), F.col("price_value").alias("unit_price"),
                "status", F.col("ordered_ts").alias("ordered_at"), F.col("updated_ts").alias("updated_at"),
                "record_hash", "source_file")
    )


def write_table(frame, path, storage_format):
    frame.write.format(storage_format).mode("overwrite").save(path)


def run_pipeline(spark, input_path, output_path, storage_format="delta"):
    """Rebuild snapshots from immutable raw history, including late corrections."""
    if storage_format not in ("delta", "parquet"):
        raise ValueError("storage_format must be delta or parquet")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    root = output_path.rstrip("/")
    bronze = bronze_orders(spark, input_path).cache()
    validated = validated_orders(bronze).cache()
    silver = silver_orders(validated).cache()
    rejected = validated.filter(F.size("errors") > 0).select(
        "record_hash", "source_file", "raw_json", "errors"
    )
    try:
        silver.createOrReplaceTempView("silver_orders")
        gold = spark.sql(GOLD_SQL)
        total = bronze.count()
        bad = rejected.count()
        rows = silver.count()
        metrics = {
            "input_records": total, "valid_events": total - bad,
            "rejected_records": bad, "silver_order_lines": rows,
            "superseded_valid_events": total - bad - rows,
        }
        # The checks below protect reconciliation before publishing output tables.
        assert metrics["valid_events"] >= rows
        assert rows == silver.select("order_line_id").distinct().count()
        for name, frame in (
            ("bronze/orders", bronze), ("silver/orders", silver),
            ("silver/quarantine", rejected), ("gold/daily_sales", gold),
            ("gold/quality_metrics", spark.createDataFrame([metrics])),
        ):
            write_table(frame, f"{root}/{name}", storage_format)
        return metrics
    finally:
        for frame in (silver, validated, bronze):
            frame.unpersist()
        spark.catalog.dropTempView("silver_orders")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", default=".")
    parser.add_argument("--output", default="warehouse")
    parser.add_argument("--format", choices=["delta", "parquet"], default="delta")
    args = parser.parse_args()
    spark = build_session(args.format)
    try:
        print(json.dumps(run_pipeline(spark, args.input, args.output, args.format), indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
