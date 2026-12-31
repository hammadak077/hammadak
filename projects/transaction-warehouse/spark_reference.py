"""Optional Spark batch staging reference for Databricks or local PySpark.

Run after generating the demo data; see README. This script is a reference,
not the tested SQLite implementation or an existing production environment.
"""
import argparse

from pyspark.sql import SparkSession, Window, functions as F, types as T

FIELDS = ["transaction_id", "customer_id", "product_id", "category", "date",
          "region", "quantity", "unit_price"]
SCHEMA = T.StructType([T.StructField(name, T.StringType()) for name in FIELDS] +
                      [T.StructField("_corrupt_record", T.StringType())])


def prepare(spark, source, target):
    csv = (spark.read.option("header", True).schema(SCHEMA).csv(f"{source}/*.csv")
           .withColumn("source_file", F.input_file_name()))
    jsonl = (spark.read.schema(SCHEMA).json(f"{source}/*.jsonl")
             .withColumn("source_file", F.input_file_name()))
    raw = csv.unionByName(jsonl)
    for name in FIELDS:
        raw = raw.withColumn(name, F.trim(F.col(name)))
    # try_cast avoids failed casts for malformed values in ANSI mode.
    typed = (raw.withColumn("transaction_date", F.expr("try_cast(date AS DATE)"))
             .withColumn("quantity_int", F.expr("try_cast(quantity AS INT)"))
             .withColumn("price_decimal", F.expr("try_cast(unit_price AS DECIMAL(18,2))"))
             .withColumn("unit_price_cents", (F.col("price_decimal") * 100).cast("long"))
             .withColumn("region", F.initcap("region")))
    missing = F.lit(False)
    for name in FIELDS:
        missing = missing | F.col(name).isNull() | (F.col(name) == "")
    reason = (F.when(F.col("_corrupt_record").isNotNull(), "invalid_source_record")
              .when(missing, "missing_required_field")
              .when(F.col("transaction_date").isNull() | F.col("quantity_int").isNull() |
                    ~F.col("quantity_int").between(1, 10000) |
                    F.col("price_decimal").isNull() | ~F.col("unit_price_cents").between(1, 100000000) |
                    ~F.col("unit_price").rlike(r"^[+]?[0-9]+(?:\.[0-9]{1,2})?$"), "invalid_date_quantity_or_price")
              .when(~F.col("region").isin("North", "South", "East", "West"), "invalid_region"))
    checked = typed.withColumn("reason", reason)
    invalid = checked.filter(F.col("reason").isNotNull())
    valid = checked.filter(F.col("reason").isNull())
    # Deterministic order within the batch. Same-ID identical payloads are interchangeable.
    window = Window.partitionBy("transaction_id").orderBy("source_file", "customer_id", "product_id", "date", "quantity", "unit_price")
    ranked = valid.withColumn("row_rank", F.row_number().over(window))
    duplicate = ranked.filter("row_rank > 1").drop("row_rank").withColumn("reason", F.lit("duplicate_transaction_id"))
    unique = ranked.filter("row_rank = 1")
    conflict_products = (unique.groupBy("product_id").agg(F.countDistinct("category").alias("categories"))
                         .filter("categories > 1").select("product_id"))
    product_conflicts = unique.join(conflict_products, "product_id", "inner").drop("row_rank").withColumn("reason", F.lit("product_category_conflict"))
    final = unique.join(conflict_products, "product_id", "left_anti")
    quarantine = invalid.unionByName(duplicate).unionByName(product_conflicts)
    stage = final.select("transaction_id", "customer_id", "product_id", "category",
                         "transaction_date", "region", F.col("quantity_int").alias("quantity"),
                         "unit_price_cents", "source_file")
    stage.write.mode("overwrite").parquet(f"{target}/validated_transactions")
    quarantine.write.mode("overwrite").parquet(f"{target}/quarantine")
    print({"validated": stage.count(), "quarantined": quarantine.count()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", required=True)
    parser.add_argument("--target", required=True, help="Dedicated demo staging directory; overwritten on run")
    args = parser.parse_args()
    spark = SparkSession.builder.appName("TransactionStagingDemo").getOrCreate()
    try:
        prepare(spark, args.source.rstrip("/"), args.target.rstrip("/"))
    finally:
        spark.stop()
