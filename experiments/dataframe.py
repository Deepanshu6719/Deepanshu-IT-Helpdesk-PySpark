from pathlib import Path

from pyspark.sql import SparkSession

BASE_DIR = Path(__file__).resolve().parent.parent
EXAMPLE_DIR = BASE_DIR / "data" / "module3_examples"


def main():
    spark = (
        SparkSession.builder
        .appName("DataFrame JSON and Parquet")
        .master("local[4]")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    try:
        employees_json = (
            spark.read
            .option("multiLine", True)
            .json(str(EXAMPLE_DIR / "employee.json"))
        )

        print("JSON schema and records:")
        employees_json.printSchema()
        employees_json.select(
            "employee_code",
            "tickets_resolved",
        ).show()

        parquet_path = EXAMPLE_DIR / "employees_parquet"

        employees_json.write.mode("overwrite").parquet(
            str(parquet_path)
        )

        employees_parquet = spark.read.parquet(str(parquet_path))

        print("Parquet schema and records:")
        employees_parquet.printSchema()
        employees_parquet.select(
            "employee_code",
            "tickets_resolved",
        ).show()

        print("Rows read from Parquet:", employees_parquet.count())

    finally:
        spark.stop()


if __name__ == "__main__":
    main()