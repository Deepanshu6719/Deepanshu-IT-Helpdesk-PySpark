"""Summarize non-deleted helpdesk tickets. Use --inspect for Module 3 exercises."""

import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

BASE_DIR = Path(__file__).resolve().parent.parent
TICKET_PATH = BASE_DIR / "data" / "raw" / "tickets.csv"
DEPARTMENT_PATH = BASE_DIR / "data" / "raw" / "departments.csv"

ticket_schema = StructType(
    [
        StructField("id", IntegerType(), nullable=False),
        StructField("title", StringType(), nullable=False),
        StructField("description", StringType(), nullable=False),
        StructField("category_id", IntegerType(), nullable=False),
        StructField("department_id", IntegerType(), nullable=False),
        StructField("requester_id", IntegerType(), nullable=False),
        StructField("assigned_to", IntegerType(), nullable=True),
        StructField("requested_priority", StringType(), nullable=False),
        StructField("priority", StringType(), nullable=False),
        StructField("status", StringType(), nullable=False),
        StructField("created_at", TimestampType(), nullable=False),
        StructField("updated_at", TimestampType(), nullable=False),
        StructField("is_deleted", BooleanType(), nullable=False),
        StructField("deleted_at", TimestampType(), nullable=True),
    ]
)

department_schema = StructType(
    [
        StructField("id", IntegerType(), nullable=False),
        StructField("name", StringType(), nullable=False),
        StructField("created_at", TimestampType(), nullable=False),
    ]
)


def read_csv(spark, path, schema):
    return (
        spark.read.option("header", True)
        .option("enforceSchema", False)
        .schema(schema)
        .csv(str(path))
    )


def validate_inputs(tickets, departments):
    missing_fields = tickets.filter(
        F.col("id").isNull()
        | F.col("department_id").isNull()
        | F.col("status").isNull()
        | F.col("is_deleted").isNull()
    )
    invalid_count = missing_fields.count()
    if invalid_count:
        raise ValueError(f"{invalid_count} tickets are missing required report fields")

    # A null ID is invalid even when it occurs only once.
    invalid_keys = (
        departments.groupBy("id")
        .count()
        .filter(F.col("id").isNull() | (F.col("count") > 1))
        .take(5)
    )
    if invalid_keys:
        raise ValueError(f"Null or duplicate department IDs (sample): {invalid_keys}")


def source_counts(active_tickets):
    # Check the original fields independently of the derived flags and join.
    is_open = F.col("status") == "open"
    needs_agent = is_open & F.col("assigned_to").isNull()
    return active_tickets.agg(
        F.count("*").alias("total_tickets"),
        F.count(F.when(is_open, 1)).alias("open_tickets"),
        F.count(F.when(needs_agent, 1)).alias("unassigned_open_tickets"),
    ).first()


def summarize_departments(enriched_tickets):
    return enriched_tickets.groupBy("department_id", "department_name").agg(
        F.count("*").alias("total_tickets"),
        F.sum(F.when(F.col("status") == "open", 1).otherwise(0)).alias(
            "open_tickets"
        ),
        F.sum(F.when(F.col("needs_assignment"), 1).otherwise(0)).alias(
            "unassigned_open_tickets"
        ),
    )


def inspect_examples(spark, ticket_report, enriched_tickets, active_tickets):
    assignment_queue = ticket_report.filter(F.col("needs_assignment")).select(
        F.col("id").alias("ticket_id"),
        "title",
        "department_id",
        "priority",
        "status",
        "assigned_to",
    )
    print("\n----- ASSIGNMENT QUEUE -----")
    assignment_queue.show(10, truncate=False)

    print("\n----- ENRICHED TICKETS -----")
    enriched_tickets.select(
        "id", "department_id", "reference_department_id", "department_name",
        "status", "is_unassigned", "needs_assignment",
    ).show(10, truncate=False)
    enriched_tickets.explain()

    # Department 6 is Infrastructure in the training dataset.
    sample = active_tickets.filter(F.col("department_id") == 6)
    print("Department 6 before the join:", source_counts(sample))

    start = time.perf_counter()
    inferred = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(TICKET_PATH))
    )
    inferred_time = time.perf_counter() - start

    start = time.perf_counter()
    explicit = read_csv(spark, TICKET_PATH, ticket_schema)
    explicit_time = time.perf_counter() - start

    print("Inferred schema:")
    inferred.printSchema()
    print("Explicit schema:")
    explicit.printSchema()
    print(f"Inferred DataFrame setup: {inferred_time:.4f} seconds")
    print(f"Explicit DataFrame setup: {explicit_time:.4f} seconds")


def show_report(summary, expected):
    # An empty report should have zero totals, even though sum() returns NULL.
    totals = summary.agg(
        F.coalesce(F.sum("total_tickets"), F.lit(0)).alias("total_tickets"),
        F.coalesce(F.sum("open_tickets"), F.lit(0)).alias("open_tickets"),
        F.coalesce(F.sum("unassigned_open_tickets"), F.lit(0)).alias(
            "unassigned_open_tickets"
        ),
    ).first()

    if totals.asDict() != expected.asDict():
        raise ValueError(f"Report totals differ: expected {expected}, got {totals}")

    sorted_summary = summary.orderBy(
        F.col("open_tickets").desc(),
        F.col("unassigned_open_tickets").desc(),
        F.col("department_name").asc(),
        F.col("department_id").asc(),
    )
    print("\n----- DEPARTMENT WORKLOAD SUMMARY -----")
    sorted_summary.show(truncate=False)
    print("Verified report totals:", totals)


def run_report(spark, inspect=False):
    tickets = read_csv(spark, TICKET_PATH, ticket_schema)
    departments = read_csv(spark, DEPARTMENT_PATH, department_schema)
    validate_inputs(tickets, departments)

    active_tickets = tickets.filter(~F.col("is_deleted"))
    expected = source_counts(active_tickets)
    ticket_report = active_tickets.withColumn(
        "is_unassigned", F.col("assigned_to").isNull()
    ).withColumn(
        "needs_assignment", (F.col("status") == "open") & F.col("is_unassigned")
    )

    department_lookup = departments.select(
        F.col("id").alias("reference_department_id"),
        F.col("name").alias("department_name"),
    )
    enriched_tickets = ticket_report.join(
        F.broadcast(department_lookup),
        ticket_report.department_id == department_lookup.reference_department_id,
        "left",
    )

    # Keep unknown IDs in the report and count them separately.
    joined = enriched_tickets.agg(
        F.count("*").alias("rows_after_join"),
        F.count("reference_department_id").alias("matched"),
    ).first()
    print("Tickets before join:", expected.total_tickets)
    print("Tickets after join:", joined.rows_after_join)
    print("Tickets with unmatched departments:", joined.rows_after_join - joined.matched)
    if joined.rows_after_join != expected.total_tickets:
        raise ValueError("Ticket count changed after department join")

    # Reuse the department-level results for the totals and sorted display.
    summary = summarize_departments(enriched_tickets).cache()
    try:
        show_report(summary, expected)
    finally:
        summary.unpersist()

    if inspect:
        inspect_examples(spark, ticket_report, enriched_tickets, active_tickets)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--inspect", action="store_true", help="Show examples and schema timings"
    )
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("Helpdesk DataFrame Ticket Report")
        .master("local[4]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run_report(spark, inspect=args.inspect)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
