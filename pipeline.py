import argparse
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F


SALES_COLUMNS = ("sale_id", "sale_date", "category", "quantity", "unit_price")
BRONZE_SCHEMA = ", ".join(f"{name} STRING" for name in SALES_COLUMNS)


def classify_sales(bronze: DataFrame) -> DataFrame:
    typed = bronze.dropDuplicates().select(
        F.struct(*SALES_COLUMNS).alias("raw"),
        F.trim("sale_id").alias("sale_id"),
        F.expr("try_cast(trim(sale_date) AS DATE)").alias("sale_date"),
        F.lower(F.trim("category")).alias("category"),
        F.expr("try_cast(trim(quantity) AS INT)").alias("quantity"),
        F.expr("try_cast(trim(unit_price) AS DECIMAL(12, 2))").alias("unit_price"),
    )

    reason = (
        F.when(F.col("sale_id").isNull() | (F.col("sale_id") == ""), "missing_sale_id")
        .when(
            F.col("sale_date").isNull()
            | ~F.trim("raw.sale_date").rlike(r"^[0-9]{4}-[0-9]{2}-[0-9]{2}$"),
            "invalid_sale_date",
        )
        .when(F.col("category").isNull() | (F.col("category") == ""), "missing_category")
        .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity")
        .when(
            F.col("unit_price").isNull()
            | ~F.trim("raw.unit_price").rlike(r"^[0-9]+(\.[0-9]{1,2})?$"),
            "invalid_unit_price",
        )
    )
    validated = typed.withColumn("rejection_reason", reason)

    # Exact duplicates are already gone. Reject ambiguous IDs among otherwise valid rows.
    valid_rows_per_id = F.count(
        F.when(F.col("rejection_reason").isNull(), 1)
    ).over(Window.partitionBy("sale_id"))
    return validated.withColumn(
        "rejection_reason",
        F.when(
            F.col("rejection_reason").isNull() & (valid_rows_per_id > 1),
            "conflicting_sale_id",
        ).otherwise(F.col("rejection_reason")),
    )


def run_pipeline(spark: SparkSession, source: str, lake_root: str) -> DataFrame:
    lake_root = lake_root.rstrip("/")
    bronze_path = f"{lake_root}/bronze/sales"
    silver_path = f"{lake_root}/silver/sales"
    rejects_path = f"{lake_root}/silver/rejected_sales"
    gold_path = f"{lake_root}/gold/daily_sales"

    raw_sales = (
        spark.read.schema(BRONZE_SCHEMA)
        .option("header", True)
        .option("enforceSchema", False)
        .option("mode", "FAILFAST")
        .csv(source)
    )
    raw_sales.write.mode("overwrite").parquet(bronze_path)

    classified = classify_sales(spark.read.parquet(bronze_path))
    clean_sales = classified.filter("rejection_reason IS NULL").select(
        *SALES_COLUMNS,
        (F.col("quantity") * F.col("unit_price")).alias("revenue"),
    )
    rejected_sales = classified.filter("rejection_reason IS NOT NULL").select(
        "raw.*", "rejection_reason"
    )
    clean_sales.write.mode("overwrite").parquet(silver_path)
    rejected_sales.write.mode("overwrite").parquet(rejects_path)

    daily_sales = spark.read.parquet(silver_path).groupBy("sale_date", "category").agg(
        F.count("*").alias("sales_count"),
        F.sum("quantity").alias("units_sold"),
        F.sum("revenue").alias("total_revenue"),
    )
    daily_sales.write.mode("overwrite").partitionBy("sale_date").parquet(gold_path)
    # Retain the date column and its type when all rows are rejected (no partitions).
    return spark.read.schema(daily_sales.schema).parquet(gold_path)


def main() -> None:
    parser = argparse.ArgumentParser(description="Build a daily sales report with PySpark.")
    parser.add_argument("--source", type=Path, default=Path("data/sales.csv"))
    parser.add_argument("--lake-root", type=Path, default=Path("lake"))
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName("sales-data-lake")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("WARN")
        report = run_pipeline(spark, args.source.resolve().as_uri(), args.lake_root.resolve().as_uri())
        report.orderBy("sale_date", "category").show(truncate=False)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
