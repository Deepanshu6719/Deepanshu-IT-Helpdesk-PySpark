import time
from statistics import median

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


def classify_priority(priority):
    if priority == "urgent":
        return "Critical"
    elif priority == "high":
        return "Important"
    elif priority == "medium":
        return "Normal"
    elif priority == "low":
        return "Minor"
    else:
        return "Unknown"


def apply_builtin(df):
    return df.withColumn(
        "priority_label",
        F.when(F.col("priority") == "urgent", "Critical")
        .when(F.col("priority") == "high", "Important")
        .when(F.col("priority") == "medium", "Normal")
        .when(F.col("priority") == "low", "Minor")
        .otherwise("Unknown"),
    )


def apply_udf(df):
    priority_udf = F.udf(
        classify_priority,
        StringType(),
    )

    return df.withColumn(
        "priority_label",
        priority_udf(F.col("priority")),
    )


def generate_benchmark_data(spark):
    return spark.range(
        0,
        1_200_000,
        numPartitions=8,
    ).withColumn(
        "priority",
        F.array(
            F.lit("high"),
            F.lit("medium"),
            F.lit("urgent"),
            F.lit("low"),
            F.lit(None).cast("string"),
            F.lit("invalid"),
        )[(F.col("id") % 6).cast("int")],
    )


def priority_summary(df):
    return (
        df.groupBy("priority", "priority_label")
        .count()
        .orderBy("priority", "priority_label")
        .collect()
    )


def validate_results(builtin_df, udf_df):
    builtin_result = priority_summary(builtin_df)
    udf_result = priority_summary(udf_df)

    if builtin_result != udf_result:
        raise ValueError("Built-in and UDF results differ")

    expected = {
        ("urgent", "Critical"),
        ("high", "Important"),
        ("medium", "Normal"),
        ("low", "Minor"),
        (None, "Unknown"),
        ("invalid", "Unknown"),
    }
    if {(row.priority, row.priority_label) for row in builtin_result} != expected:
        raise ValueError("Unexpected priority classification")

    print("Validation passed: Both results match the expected labels.")


def benchmark_performance(builtin_df, udf_df):
    builtin_times = []
    udf_times = []

    print("\n----- PERFORMANCE BENCHMARK -----")

    for run in range(4):
        datasets = [
            ("Built-in", builtin_df, builtin_times),
            ("Python UDF", udf_df, udf_times),
        ]

        if run % 2:
            datasets.reverse()
        for name, df, timings in datasets:
            start = time.perf_counter()

            priority_summary(df)

            elapsed = time.perf_counter() - start

            timings.append(elapsed)

            print(f"Run {run + 1} - {name}: {elapsed:.4f}s")

    builtin_median = median(builtin_times)
    udf_median = median(udf_times)

    ratio = udf_median / builtin_median

    time_reduction = ((udf_median - builtin_median) / udf_median) * 100

    print("\n----- BENCHMARK RESULTS -----")
    print(f"Built-in median: {builtin_median:.4f}s")
    print(f"Python UDF median: {udf_median:.4f}s")
    print(f"UDF / Built-in time ratio: {ratio:.2f}x")
    print(f"Built-in time reduction: {time_reduction:.2f}%")

def main():
    spark = (
        SparkSession.builder.appName("Helpdesk UDF Benchmark")
        .master("local[4]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        df = generate_benchmark_data(spark)

        builtin_df = apply_builtin(df)
        udf_df = apply_udf(df)

        print("Total records:", df.count())

        validate_results(builtin_df, udf_df)
        benchmark_performance(builtin_df, udf_df)
        print("\n----- PRIORITY CLASSIFICATION -----")

        (
            builtin_df.groupBy("priority", "priority_label")
            .count()
            .orderBy("priority")
            .show()
        )
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
