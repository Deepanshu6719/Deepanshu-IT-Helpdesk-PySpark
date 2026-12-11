from pathlib import Path
from pyspark.sql.functions import col
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    BooleanType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)
import time

BASE_DIR = Path(__file__).resolve().parent.parent
TICKET_PATH = BASE_DIR / "data" / "raw" / "tickets.csv"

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


def main():
    spark = (
        SparkSession.builder.appName("Helpdesk DataFrame Ticket Report")
        .master("local[4]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        tickets = (
            spark.read.option("header", True)
            .option("enforceSchema", False)
            .schema(ticket_schema)
            .csv(str(TICKET_PATH))
        )

        tickets.printSchema()
        print("Total tickets:", tickets.count())

        tickets.select(
            "id",
            "status",
            "assigned_to",
            "is_deleted",
            "created_at",
            "deleted_at",
        ).show(5, truncate=False)
        invalid_report_rows = tickets.filter(
            col("id").isNull()
            | col("department_id").isNull()
            | col("status").isNull()
            | col("is_deleted").isNull()
        )

        invalid_count = invalid_report_rows.count()

        print("Tickets missing required report fields:", invalid_count)

        if invalid_count > 0:
            invalid_report_rows.show(5, truncate=False)
            raise ValueError("Required report fields contain missing values")

        active_tickets = tickets.filter(col("is_deleted") == False)

        ticket_report = active_tickets.withColumn(
            "is_unassigned",
            col("assigned_to").isNull(),
        ).withColumn(
            "needs_assignment",
            (col("status") == "open") & col("is_unassigned"),
        )

        ticket_report.select(
            "id",
            "department_id",
            "status",
            "assigned_to",
            "is_unassigned",
            "needs_assignment",
        ).show(10, truncate=False)

        assignment_queue = ticket_report.filter(col("needs_assignment")).select(
            col("id").alias("ticket_id"),
            "title",
            "department_id",
            "priority",
            "status",
            "assigned_to",
        )

        print("Active tickets needing assignment:", assignment_queue.count())
        assignment_queue.show(10, truncate=False)

        start = time.perf_counter()

        inferred_tickets = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(TICKET_PATH))
        )

        inferred_setup_time = time.perf_counter() - start

        start = time.perf_counter()

        explicit_tickets = (
            spark.read.option("header", True)
            .option("enforceSchema", False)
            .schema(ticket_schema)
            .csv(str(TICKET_PATH))
        )

        explicit_setup_time = time.perf_counter() - start

        print("Inferred schema:")
        inferred_tickets.printSchema()

        print("Explicit schema:")
        explicit_tickets.printSchema()

        print(f"Inferred DataFrame setup: {inferred_setup_time:.4f} seconds")
        print(f"Explicit DataFrame setup: {explicit_setup_time:.4f} seconds")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
