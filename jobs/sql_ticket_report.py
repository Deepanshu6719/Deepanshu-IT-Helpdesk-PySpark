from pyspark.sql import SparkSession, functions as F
from jobs.dataframe_ticket_report import (
    TICKET_PATH,
    DEPARTMENT_PATH,
    ticket_schema,
    department_schema,
    read_csv,
    validate_inputs,
    summarize_departments,
)


def summarize_departments_sql(spark):
    return spark.sql("""
        SELECT
            t.department_id,
            d.name AS department_name,
            COUNT(*) AS total_tickets,
            SUM(
                CASE WHEN t.status = 'open'
                THEN 1 ELSE 0 END
            ) AS open_tickets,
            SUM(
                CASE WHEN t.status = 'open'
                    AND t.assigned_to IS NULL
                THEN 1 ELSE 0 END
            ) AS unassigned_open_tickets
        FROM tickets AS t
        LEFT JOIN departments AS d
            ON t.department_id = d.id
        WHERE t.is_deleted = FALSE
        GROUP BY t.department_id, d.name
    """)


def summarize_departments_df(tickets, departments):
    active_tickets = tickets.filter(~F.col("is_deleted"))

    ticket_report = active_tickets.withColumn(
        "needs_assignment", (F.col("status") == "open") & F.col("assigned_to").isNull()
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

    return summarize_departments(enriched_tickets)


def validate_results(sql_summary, df_summary):
    if sql_summary.columns != df_summary.columns:
        raise ValueError("Report columns do not match")

    sql_rows = sql_summary.orderBy("department_id").collect()
    df_rows = df_summary.orderBy("department_id").collect()

    if sql_rows != df_rows:
        raise ValueError("SQL and DataFrame results differ")

    print("Validation passed: SQL and DataFrame results match.")


def compare_execution_plans(sql_summary, df_summary):
    print("\n----- SQL EXECUTION PLAN -----")
    sql_summary.explain()

    print("\n----- DATAFRAME EXECUTION PLAN -----")
    df_summary.explain()


def run_report(spark):
    tickets = read_csv(spark, TICKET_PATH, ticket_schema)
    departments = read_csv(spark, DEPARTMENT_PATH, department_schema)

    validate_inputs(tickets, departments)

    tickets.createOrReplaceTempView("tickets")
    departments.createOrReplaceTempView("departments")

    sql_summary = summarize_departments_sql(spark)
    df_summary = summarize_departments_df(tickets, departments)

    validate_results(sql_summary, df_summary)
    compare_execution_plans(sql_summary, df_summary)

    sql_summary.orderBy("department_id").show(truncate=False)


def main():
    spark = (
        SparkSession.builder.appName("Helpdesk SQL Ticket Report")
        .master("local[4]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        run_report(spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
