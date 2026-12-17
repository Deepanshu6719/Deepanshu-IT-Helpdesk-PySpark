import time
from statistics import median

from pyspark.sql import SparkSession, functions as F

from jobs.dataframe_ticket_report import (
    BASE_DIR,
    TICKET_PATH,
    ticket_schema,
    read_csv,
)

JSON_PATH = TICKET_PATH.with_suffix(".jsonl")
PARQUET_PATH = BASE_DIR / "data" / "processed" / "tickets_parquet"
PARTITIONED_PATH = BASE_DIR / "data" / "processed" / "tickets_by_status"


def read_json(spark):
    return (
        spark.read.schema(ticket_schema)
        .option("multiLine", False)
        .option("mode", "FAILFAST")
        .json(str(JSON_PATH))
    )


def validate_datasets(csv_df, json_df):
    csv_count = csv_df.count()
    json_count = json_df.count()

    print("CSV records:", csv_count)
    print("JSON records:", json_count)

    if csv_count != json_count:
        raise ValueError("Record counts do not match")

    if csv_df.dtypes != json_df.dtypes:
        raise ValueError("Column names or data types differ")

    if (
        not csv_df.exceptAll(json_df).isEmpty()
        or not json_df.exceptAll(csv_df).isEmpty()
    ):
        raise ValueError("Dataset contents do not match")

    print("Validation passed: CSV and JSON datasets match.")


def write_parquet(df):
    (
        df.write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(PARQUET_PATH))
    )

    print("Parquet dataset generated successfully.")


def compare_file_sizes():
    csv_size = TICKET_PATH.stat().st_size
    json_size = JSON_PATH.stat().st_size

    parquet_size = sum(file.stat().st_size for file in PARQUET_PATH.rglob("*.parquet"))

    print("\n----- FILE SIZE COMPARISON -----")

    for name, size in [
        ("CSV", csv_size),
        ("JSON", json_size),
        ("Parquet", parquet_size),
    ]:
        print(f"{name}: {size:,} bytes ({size / 1024:.2f} KiB)")

    reduction = (1 - parquet_size / csv_size) * 100

    print(f"Storage reduction vs CSV: {reduction:.2f}%")


def status_summary(df):
    return df.groupBy("status").count()


def compare_read_performance(csv_df, parquet_df):
    csv_times = []
    parquet_times = []

    # Warm-up runs
    csv_result = dict(status_summary(csv_df).collect())
    parquet_result = dict(status_summary(parquet_df).collect())

    if csv_result != parquet_result:
        raise ValueError("Status aggregation results differ")

    for run in range(4):
        datasets = [
            ("CSV", csv_df, csv_times),
            ("Parquet", parquet_df, parquet_times),
        ]

        if run % 2:
            datasets.reverse()

        for name, df, timings in datasets:
            start = time.perf_counter()

            status_summary(df).collect()

            elapsed = time.perf_counter() - start
            timings.append(elapsed)

            print(f"Run {run + 1} - {name}: {elapsed:.4f}s")

    print("\n----- READ PERFORMANCE -----")
    print(f"CSV median: {median(csv_times):.4f}s")
    print(f"Parquet median: {median(parquet_times):.4f}s")


def analyze_partition_columns(df):
    columns = [
        "department_id",
        "status",
        "priority",
        "category_id",
        "requester_id",
        "id",
    ]

    print("\n----- COLUMN CARDINALITY -----")

    df.agg(*[F.countDistinct(column).alias(column) for column in columns]).show()

    for column in ["department_id", "status", "priority"]:
        print(f"\n----- {column.upper()} DISTRIBUTION -----")

        df.groupBy(column).count().orderBy(F.col("count").desc()).show()

def write_partitioned_parquet(df):
    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("status")
        .parquet(str(PARTITIONED_PATH))
    )

    print("Partitioned Parquet dataset generated successfully.")

def validate_partitioned_data(spark, original_df):
    partitioned_df = spark.read.parquet(str(PARTITIONED_PATH))

    if partitioned_df.count() != original_df.count():
        raise ValueError("Partitioned dataset count mismatch")

    original_counts = dict(status_summary(original_df).collect())
    partitioned_counts = dict(status_summary(partitioned_df).collect())

    if original_counts != partitioned_counts:
        raise ValueError("Status distribution mismatch")

    print("Partitioned dataset validation passed.")

    open_tickets = partitioned_df.filter(
        F.col("status") == "open"
    )

    print("Open tickets:", open_tickets.count())

    print("\n----- PARTITION PRUNING PLAN -----")
    open_tickets.explain()
def main():
    spark = (
        SparkSession.builder.appName("Helpdesk Data Format Comparison")
        .master("local[4]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        csv_df = read_csv(spark, TICKET_PATH, ticket_schema)
        json_df = read_json(spark)

        validate_datasets(csv_df, json_df)

        write_parquet(csv_df)

        parquet_df = spark.read.parquet(str(PARQUET_PATH))

        print("Parquet records:", parquet_df.count())

        compare_file_sizes()

        compare_read_performance(csv_df, parquet_df)
        analyze_partition_columns(parquet_df)
        write_partitioned_parquet(parquet_df)
        validate_partitioned_data(spark, parquet_df)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
