from pathlib import Path
import csv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col


BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = BASE_DIR / "data" / "raw"
DIRTY_DATA_DIR = BASE_DIR / "data" / "dirty"


def main():

    spark = (
        SparkSession.builder.appName("HelpdeskDataInspection")
        .master("local[4]")
        .config("spark.driver.memory", "2g")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    try:

        tickets = (
            spark.read.option("header", True)
            .option("inferSchema", True)
            .csv(str(RAW_DATA_DIR / "tickets.csv"))
        )

        print("\n----- TICKET SCHEMA -----")
        tickets.printSchema()

        print("\n----- SAMPLE TICKETS -----")
        tickets.show(5)

        print("\n----- TOTAL TICKETS -----")
        print(tickets.count())

        print("\n----- RESOLVED TICKETS -----")

        resolved_tickets = tickets.filter(col("status") == "resolved")

        print(resolved_tickets.count())

        print("\n----- TICKETS BY STATUS -----")

        (tickets.groupBy("status").count().orderBy(col("count").desc()).show())

        ticket_statuses = tickets.select("status").rdd
        status_pairs = ticket_statuses.map(lambda row: (row["status"], 1))

        print("Sample status pairs:", status_pairs.take(5))
        status_counts = status_pairs.reduceByKey(lambda a, b: a + b)
        print(
            "RDD tickets by status:",
            status_counts.takeOrdered(5, key=lambda pair: -pair[1]),
        )
        departments = spark.read.option("header", True).csv(
            str(RAW_DATA_DIR / "departments.csv")
        )

        department_names = spark.sparkContext.broadcast(
            {
                int(row["id"]): row["name"]
                for row in departments.select("id", "name").collect()
            }
        )

        ticket_departments = tickets.select("id", "department_id").rdd.map(
            lambda row: (
                row["id"],
                department_names.value.get(row["department_id"], "Unknown"),
            )
        )

        print("Sample ticket departments:", ticket_departments.take(5))
        print("\n----- TICKETS BY PRIORITY -----")

        (tickets.groupBy("priority").count().orderBy(col("count").desc()).show())

        (
            tickets.select("id", "title", "status")
            .filter(col("priority") == "urgent")
            .show()
        )

        tickets.groupBy("department_id").count().orderBy(col("count").desc()).show()
        count_unassigned = tickets.filter(col("assigned_to").isNull()).count()
        print(count_unassigned)
        dirty_ticket_path = DIRTY_DATA_DIR / "tickets.csv"
        dirty_tickets = spark.read.option("header", True).csv(str(dirty_ticket_path))

        valid_priorities = {"low", "medium", "high", "urgent"}
        invalid_priority_count = spark.sparkContext.accumulator(0)

        def check_priority(row):
            priority = (row["priority"] or "").strip()
            if priority not in valid_priorities:
                invalid_priority_count.add(1)

        dirty_tickets.select("priority").rdd.foreach(check_priority)
        print("Invalid priority rows (accumulator):", invalid_priority_count.value)

        with dirty_ticket_path.open(newline="", encoding="utf-8") as file:
            critical_count = sum(
                1 for row in csv.DictReader(file)
                if row["priority"].strip() == "critical"
            )

        print("Critical rows (CSV check):", critical_count)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
