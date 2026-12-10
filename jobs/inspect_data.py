from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

BASE_DIR = Path(__file__).resolve().parent.parent
RAW_DATA_DIR = BASE_DIR / "data" / "raw"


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
        print("\n----- TICKETS BY PRIORITY -----")

        (tickets.groupBy("priority").count().orderBy(col("count").desc()).show())

        (tickets.select("id", "title", "status").filter(
            col("priority") == "urgent"
        ).show())

        tickets.groupBy("department_id").count().orderBy(col("count").desc()).show()
        count_unassigned=tickets.filter(col("assigned_to").isNull()).count()
        print(count_unassigned)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
