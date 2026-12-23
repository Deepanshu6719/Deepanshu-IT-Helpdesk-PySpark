"""Build and validate the four Module 5 reports. Use --inspect for sample rows."""

import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from jobs.data_cleaning import CLEANING_OUTPUT_DIR, DIRTY_DATA_DIR
from jobs.dataframe_ticket_report import read_csv

TOP_N = 3
TICKET_COLUMNS = [
    "id",
    "department_id",
    "assigned_to",
    "status",
    "created_at",
    "is_deleted",
    "invalid_status",
    "department_mismatch",
    "has_data_issue",
]
STATUS_EVENTS_PATH = DIRTY_DATA_DIR / "ticket_status_events.csv"
ANALYTICS_OUTPUT_DIR = CLEANING_OUTPUT_DIR / "analytics"
STATUS_EVENT_SCHEMA = """
    id INT,
    ticket_id INT,
    old_status STRING,
    new_status STRING,
    changed_by INT,
    changed_at TIMESTAMP
"""


def read_processed_dataset(spark, dataset_name):
    dataset_path = CLEANING_OUTPUT_DIR / dataset_name

    if not dataset_path.is_dir():
        raise FileNotFoundError(f"Processed dataset not found: {dataset_path}")

    return spark.read.parquet(str(dataset_path))


def read_inputs(spark):
    clean = read_processed_dataset(spark, "clean_tickets")
    flagged = read_processed_dataset(spark, "flagged_tickets")
    users = read_processed_dataset(spark, "clean_users")
    if dict(clean.dtypes) != dict(flagged.dtypes):
        raise ValueError("Clean and flagged ticket schemas differ")

    for df, columns, name in [
        (clean, TICKET_COLUMNS, "tickets"),
        (users, ["id"], "users"),
    ]:
        missing = set(columns) - set(df.columns)
        if missing:
            raise ValueError(f"Missing columns in {name}: {sorted(missing)}")

    def select_tickets(df, expected_flag):
        return df.select(*TICKET_COLUMNS).withColumn(
            "expected_flag", F.lit(expected_flag)
        )

    tickets = select_tickets(clean, False).unionByName(select_tickets(flagged, True))
    return tickets, users.select("id")


def validate_analytics_tickets(tickets):
    wrong_flag = ~F.col("has_data_issue").eqNullSafe(F.col("expected_flag"))
    stats = tickets.agg(
        F.count("*").alias("total"),
        F.countDistinct("id").alias("unique_ids"),
        F.count_if("has_data_issue").alias("flagged"),
        F.count_if(wrong_flag).alias("wrong_flags"),
        F.count_if(
            F.col("is_deleted").isNull()
            | F.col("department_mismatch").isNull()
            | F.col("invalid_status").isNull()
        ).alias("missing_flags"),
    ).first()
    if stats.total == 0 or stats.total != stats.unique_ids:
        raise ValueError("Expected non-empty tickets with unique, non-null IDs")
    if stats.wrong_flags:
        raise ValueError("Ticket quality flags do not match their source datasets")
    if stats.missing_flags:
        raise ValueError("A deletion, department mismatch or status flag is null")

    print(
        f"Tickets: {stats.total} | Clean: {stats.total - stats.flagged} | Flagged: {stats.flagged}"
    )
    return stats.total


def profile_analytics_tickets(tickets):
    print("\n----- TICKET DELETION PROFILE -----")

    tickets.groupBy("is_deleted").count().show()

    print("\n----- STATUS AND ASSIGNMENT PROFILE -----")

    (
        tickets.groupBy("status")
        .agg(
            F.count("*").alias("total_tickets"),
            F.count("assigned_to").alias("assigned_tickets"),
            F.count_if(F.col("assigned_to").isNull()).alias("unassigned_tickets"),
            F.count_if(F.col("has_data_issue")).alias("flagged_tickets"),
            F.countDistinct("assigned_to").alias("distinct_assignees"),
        )
        .orderBy("status")
        .show(truncate=False)
    )


def get_completed_tickets(tickets):
    return tickets.filter(
        F.col("status").isin("resolved", "closed")
        & F.col("assigned_to").isNotNull()
        & F.col("department_id").isNotNull()
        & ~F.col("invalid_status")
        & ~F.col("department_mismatch")
    )


def calculate_agent_performance(completed_tickets):
    return (
        completed_tickets.groupBy("department_id", "assigned_to")
        .agg(
            F.count_if(F.col("status") == "resolved").alias("resolved_tickets"),
            F.count_if(F.col("status") == "closed").alias("closed_tickets"),
            F.count("*").alias("completed_tickets"),
            F.count_if(F.col("has_data_issue")).alias("flagged_completed_tickets"),
        )
        .withColumnRenamed("assigned_to", "agent_id")
    )


def validate_agent_performance(completed_tickets, agent_performance):
    input_count = completed_tickets.count()

    metrics = agent_performance.agg(
        F.count("*").alias("agent_department_groups"),
        F.countDistinct("agent_id").alias("agents"),
        F.sum("resolved_tickets").alias("resolved"),
        F.sum("closed_tickets").alias("closed"),
        F.sum("completed_tickets").alias("completed"),
        F.sum("flagged_completed_tickets").alias("flagged"),
    ).first()

    print("\n----- AGENT PERFORMANCE VALIDATION -----")

    print("Eligible input tickets:", input_count)
    print("Agent-department groups:", metrics.agent_department_groups)
    print("Distinct agents:", metrics.agents)
    print("Resolved tickets:", metrics.resolved)
    print("Closed tickets:", metrics.closed)
    print("Completed tickets:", metrics.completed)
    print("Flagged completed tickets:", metrics.flagged)

    if input_count == 0:
        raise ValueError("No eligible completed tickets found")

    if input_count != metrics.completed:
        raise ValueError("Completed ticket aggregation mismatch")

    if metrics.completed != metrics.resolved + metrics.closed:
        raise ValueError("Completed ticket totals do not reconcile")

    print("Agent performance validation passed.")


def rank_agents(agent_performance):
    performance_window = Window.partitionBy("department_id").orderBy(
        F.col("completed_tickets").desc()
    )

    position_window = Window.partitionBy("department_id").orderBy(
        F.col("completed_tickets").desc(), F.col("agent_id").asc()
    )

    return agent_performance.withColumns(
        {
            "position": F.row_number().over(position_window),
            "performance_rank": F.rank().over(performance_window),
            "dense_performance_rank": F.dense_rank().over(performance_window),
        }
    )


def inspect_performance_ties(agent_performance):
    tied_agents = (
        agent_performance.groupBy("department_id", "completed_tickets")
        .agg(
            F.count("*").alias("agent_count"),
            F.sort_array(F.collect_list("agent_id")).alias("agent_ids"),
        )
        .filter(F.col("agent_count") > 1)
    )

    print("\n----- AGENT PERFORMANCE TIES -----")

    tied_agents.orderBy("department_id", F.col("completed_tickets").desc()).show(
        50, truncate=False
    )


def get_top_agents(agent_rankings, top_n=TOP_N):
    if top_n <= 0:
        raise ValueError("top_n must be greater than zero")

    return agent_rankings.filter(F.col("position") <= top_n)


def validate_top_agents(agent_performance, top_agents, top_n=TOP_N, inspect=False):
    expected_counts = (
        agent_performance.groupBy("department_id")
        .agg(F.countDistinct("agent_id").alias("available_agents"))
        .withColumn("expected_agents", F.least(F.col("available_agents"), F.lit(top_n)))
    )

    actual_counts = top_agents.groupBy("department_id").agg(
        F.count("*").alias("selected_agents"),
        F.countDistinct("agent_id").alias("unique_agents"),
    )

    validation_df = expected_counts.join(
        actual_counts, on="department_id", how="left"
    ).na.fill(
        {
            "selected_agents": 0,
            "unique_agents": 0,
        }
    )

    print("\n----- TOP AGENT VALIDATION -----")

    if inspect:
        validation_df.orderBy("department_id").show(truncate=False)

    invalid_departments = validation_df.filter(
        (F.col("expected_agents") != F.col("selected_agents"))
        | (F.col("selected_agents") != F.col("unique_agents"))
    )

    if not invalid_departments.isEmpty():
        raise ValueError("Invalid Top N agent counts or duplicate agents")

    print("Top N count and uniqueness validation passed.")


def compare_ranking_methods(agent_rankings, top_n=TOP_N):
    comparison = agent_rankings.groupBy("department_id").agg(
        F.count_if(F.col("position") <= top_n).alias("row_number_count"),
        F.count_if(F.col("performance_rank") <= top_n).alias("rank_count"),
        F.count_if(F.col("dense_performance_rank") <= top_n).alias("dense_rank_count"),
    )

    print("\n----- RANKING METHOD COMPARISON -----")

    comparison.orderBy("department_id").show(truncate=False)


def build_agent_reports(active_tickets, users, inspect):
    completed = get_completed_tickets(active_tickets)
    performance = calculate_agent_performance(completed).cache()
    validate_agent_performance(completed, performance)

    # Existence check only. The current assignee may differ from the event actor.
    known_agents = users.select(F.col("id").alias("agent_id"))
    missing_agents = performance.join(known_agents, "agent_id", "left_anti")
    if not missing_agents.isEmpty():
        raise ValueError("Completed tickets reference unknown assignees")

    rankings = rank_agents(performance).cache()
    top_agents = get_top_agents(rankings)
    validate_top_agents(performance, top_agents, inspect=inspect)
    if inspect:
        inspect_performance_ties(performance)
        compare_ranking_methods(rankings)
        rankings.orderBy("department_id", "position").show(30, truncate=False)
        top_agents.orderBy("department_id", "position").show(50, truncate=False)
    performance.unpersist()
    return rankings, top_agents


def get_workload_tickets(active_tickets):
    return active_tickets.filter(
        F.col("created_at").isNotNull()
        & F.col("department_id").isNotNull()
        & ~F.col("department_mismatch")
    ).withColumn("created_date", F.to_date("created_at"))


def calculate_daily_workload(workload_tickets):
    return workload_tickets.groupBy("department_id", "created_date").agg(
        F.count("*").alias("daily_tickets")
    )


def profile_daily_workload(daily_workload):
    print("\n----- DAILY WORKLOAD PROFILE -----")

    workload_profile = (
        daily_workload.groupBy("department_id")
        .agg(
            F.min("created_date").alias("start_date"),
            F.max("created_date").alias("end_date"),
            F.count("*").alias("available_days"),
            F.sum("daily_tickets").alias("total_tickets"),
            F.max("daily_tickets").alias("peak_daily_tickets"),
            F.round(F.avg("daily_tickets"), 2).alias("avg_active_day_tickets"),
        )
        .withColumn(
            "calendar_days", F.datediff(F.col("end_date"), F.col("start_date")) + 1
        )
        .withColumn("missing_days", F.col("calendar_days") - F.col("available_days"))
    )

    workload_profile.orderBy("department_id").show(truncate=False)


def validate_daily_workload(workload_tickets, daily_workload):
    input_count = workload_tickets.count()

    metrics = daily_workload.agg(
        F.count("*").alias("daily_records"),
        F.countDistinct("department_id").alias("departments"),
        F.sum("daily_tickets").alias("total_tickets"),
    ).first()

    print("\n----- DAILY WORKLOAD VALIDATION -----")

    print("Eligible tickets:", input_count)
    print("Daily records:", metrics.daily_records)
    print("Departments:", metrics.departments)
    print("Total aggregated tickets:", metrics.total_tickets)

    if input_count == 0:
        raise ValueError("No eligible workload tickets")

    if input_count != metrics.total_tickets:
        raise ValueError("Daily workload ticket counts do not match")

    print("Daily workload validation passed.")


def generate_department_calendar(daily_workload):
    date_boundaries = daily_workload.agg(
        F.min("created_date").alias("start_date"),
        F.max("created_date").alias("end_date"),
    )

    departments = daily_workload.select("department_id").distinct()

    department_ranges = departments.crossJoin(date_boundaries)

    calendar = department_ranges.select(
        "department_id",
        F.explode(F.sequence(F.col("start_date"), F.col("end_date"))).alias(
            "created_date"
        ),
    )

    return calendar


def complete_daily_workload(calendar, daily_workload):
    return (
        calendar.join(daily_workload, on=["department_id", "created_date"], how="left")
        .withColumn("is_zero_ticket_day", F.col("daily_tickets").isNull())
        .na.fill(
            {
                "daily_tickets": 0,
            }
        )
    )


def validate_department_calendar(daily_workload, complete_workload):
    original_metrics = daily_workload.agg(
        F.countDistinct("department_id").alias("departments"),
        F.count("*").alias("original_records"),
        F.sum("daily_tickets").alias("original_tickets"),
        F.min("created_date").alias("start_date"),
        F.max("created_date").alias("end_date"),
    ).first()

    calendar_days = (original_metrics.end_date - original_metrics.start_date).days + 1

    expected_records = calendar_days * original_metrics.departments

    completed_metrics = complete_workload.agg(
        F.count("*").alias("calendar_records"),
        F.sum("daily_tickets").alias("total_tickets"),
        F.count_if(F.col("is_zero_ticket_day")).alias("zero_ticket_days"),
    ).first()

    print("\n----- CALENDAR VALIDATION -----")

    print("Departments:", original_metrics.departments)
    print("Start date:", original_metrics.start_date)
    print("End date:", original_metrics.end_date)
    print("Calendar days:", calendar_days)
    print("Original records:", original_metrics.original_records)
    print("Expected records:", expected_records)
    print("Calendar records:", completed_metrics.calendar_records)
    print("Zero-ticket days:", completed_metrics.zero_ticket_days)
    print("Total tickets:", completed_metrics.total_tickets)

    if completed_metrics.calendar_records != expected_records:
        raise ValueError("Calendar record count mismatch")

    if completed_metrics.total_tickets != original_metrics.original_tickets:
        raise ValueError("Ticket volume changed after calendar generation")

    if completed_metrics.zero_ticket_days != (
        expected_records - original_metrics.original_records
    ):
        raise ValueError("Zero-ticket day count mismatch")

    invalid_departments = (
        complete_workload.groupBy("department_id")
        .agg(
            F.count("*").alias("total_days"),
            F.countDistinct("created_date").alias("unique_days"),
            F.min("created_date").alias("first_day"),
            F.max("created_date").alias("last_day"),
        )
        .filter(
            (F.col("total_days") != calendar_days)
            | (F.col("unique_days") != calendar_days)
            | (F.col("first_day") != original_metrics.start_date)
            | (F.col("last_day") != original_metrics.end_date)
        )
    )

    if not invalid_departments.isEmpty():
        raise ValueError("Incomplete or duplicate department dates")

    print("Calendar validation passed.")


def calculate_workload_metrics(complete_workload):
    base_window = Window.partitionBy("department_id").orderBy("created_date")

    cumulative_window = base_window.rowsBetween(
        Window.unboundedPreceding, Window.currentRow
    )

    seven_day_window = base_window.rowsBetween(-6, Window.currentRow)

    workload_metrics = complete_workload.withColumns(
        {
            "cumulative_tickets": F.sum("daily_tickets").over(cumulative_window),
            "seven_day_total": F.sum("daily_tickets").over(seven_day_window),
            "days_in_window": F.count("*").over(seven_day_window),
        }
    )

    # One row per calendar date makes seven rows back the same weekday last week.
    # Use the ordered window without a rolling frame for lag().
    workload_metrics = workload_metrics.withColumns(
        {
            "seven_day_average": F.when(
                F.col("days_in_window") == 7, F.round(F.col("seven_day_total") / 7, 2)
            ),
            "previous_day_tickets": F.lag("daily_tickets", 1).over(base_window),
            "previous_week_tickets": F.lag("daily_tickets", 7).over(base_window),
        }
    )

    return workload_metrics.withColumns(
        {
            "daily_change": F.col("daily_tickets") - F.col("previous_day_tickets"),
            "weekly_change": F.col("daily_tickets") - F.col("previous_week_tickets"),
        }
    )


def validate_workload_metrics(complete_workload, workload_metrics):
    print("\n----- WORKLOAD METRICS VALIDATION -----")

    original_count = complete_workload.count()
    stats = workload_metrics.agg(
        F.count("*").alias("total"),
        F.count("daily_change").alias("daily_comparisons"),
        F.count("weekly_change").alias("weekly_comparisons"),
    ).first()
    metrics_count = stats.total

    print("Original records:", original_count)
    print("Window records:", metrics_count)

    if original_count != metrics_count:
        raise ValueError("Window calculation changed record count")

    # Independent calendar-based windows
    date_window = Window.partitionBy("department_id").orderBy(
        F.unix_date("created_date")
    )

    cumulative_window = date_window.rangeBetween(
        Window.unboundedPreceding, Window.currentRow
    )

    seven_day_window = date_window.rangeBetween(-6, Window.currentRow)
    # Each exact date has one count. An empty frame returns NULL.
    yesterday = date_window.rangeBetween(-1, -1)
    last_week = date_window.rangeBetween(-7, -7)

    expected_metrics = complete_workload.withColumns(
        {
            "cumulative_tickets": F.sum("daily_tickets").over(cumulative_window),
            "seven_day_total": F.sum("daily_tickets").over(seven_day_window),
            "days_in_window": F.count("*").over(seven_day_window),
            "previous_day_tickets": F.max("daily_tickets").over(yesterday),
            "previous_week_tickets": F.max("daily_tickets").over(last_week),
        }
    )

    expected_metrics = expected_metrics.withColumn(
        "seven_day_average",
        F.when(
            F.col("days_in_window") == 7,
            F.round(F.avg("daily_tickets").over(seven_day_window), 2),
        ),
    )

    expected_metrics = expected_metrics.withColumns(
        {
            "daily_change": F.col("daily_tickets") - F.col("previous_day_tickets"),
            "weekly_change": F.col("daily_tickets") - F.col("previous_week_tickets"),
        }
    )

    comparison_columns = [
        "department_id",
        "created_date",
        "daily_tickets",
        "cumulative_tickets",
        "seven_day_total",
        "days_in_window",
        "seven_day_average",
        "previous_day_tickets",
        "previous_week_tickets",
        "daily_change",
        "weekly_change",
    ]

    actual = workload_metrics.select(*comparison_columns)
    expected = expected_metrics.select(*comparison_columns)

    # Equal row counts plus one duplicate-aware difference prove equality.
    if not actual.exceptAll(expected).isEmpty():
        raise ValueError("Window metric calculations differ")

    print("Running total validation passed.")
    print("Seven-day total validation passed.")
    print("Seven-day average validation passed.")
    print("Day-over-day comparisons:", stats.daily_comparisons)
    print("Same-weekday comparisons:", stats.weekly_comparisons)
    print("Workload metrics validation passed.")


def build_workload_report(active_tickets, inspect):
    eligible = get_workload_tickets(active_tickets)
    daily = calculate_daily_workload(eligible).cache()
    validate_daily_workload(eligible, daily)
    if inspect:
        profile_daily_workload(daily)

    # The synthetic extract covers the entire shared reporting period.
    calendar = generate_department_calendar(daily)
    complete = complete_daily_workload(calendar, daily).cache()
    validate_department_calendar(daily, complete)
    metrics = calculate_workload_metrics(complete).cache()
    validate_workload_metrics(complete, metrics)
    if inspect:
        metrics.filter(F.col("department_id") == 1).orderBy("created_date").show(
            15, truncate=False
        )
        metrics.agg(
            F.count("*").alias("total_records"),
            F.count("seven_day_average").alias("complete_average_records"),
            F.count_if(F.col("seven_day_average").isNull()).alias(
                "incomplete_average_records"
            ),
        ).show(vertical=True)
    complete.unpersist()
    daily.unpersist()
    return metrics


def validate_status_events(events):
    # A creation event can have a null old_status. The new status must be known.
    stats = events.agg(
        F.count("*").alias("total"),
        F.countDistinct("id").alias("unique_ids"),
        F.countDistinct("ticket_id").alias("ticket_count"),
        F.count_if(F.col("ticket_id").isNull()).alias("missing_tickets"),
        F.count_if(F.col("changed_at").isNull()).alias("missing_times"),
        F.count_if(F.col("new_status").isNull()).alias("missing_statuses"),
    ).first()

    if stats.total != stats.unique_ids:
        raise ValueError("Event IDs must be present and unique")
    if stats.missing_tickets or stats.missing_times or stats.missing_statuses:
        raise ValueError(
            f"Invalid event history: {stats.missing_tickets} missing ticket IDs, "
            f"{stats.missing_times} missing timestamps, "
            f"{stats.missing_statuses} missing new statuses"
        )
    print(f"Historical events: {stats.total} | Distinct tickets: {stats.ticket_count}")
    return stats.ticket_count


def rank_status_events(events):
    latest_event_window = Window.partitionBy("ticket_id").orderBy(
        F.col("changed_at").desc(), F.col("id").desc()
    )

    return events.withColumn("position", F.row_number().over(latest_event_window))


def get_latest_status_events(ranked_events):
    return ranked_events.filter(F.col("position") == 1).select(
        "ticket_id",
        F.col("id").alias("latest_event_id"),
        F.col("old_status").alias("previous_status"),
        F.col("new_status").alias("latest_status"),
        F.col("changed_by").alias("latest_changed_by"),
        F.col("changed_at").alias("latest_changed_at"),
    )


def compare_ticket_statuses(tickets, latest_events):
    ticket_statuses = tickets.select(
        F.col("id").alias("original_ticket_id"), F.col("status").alias("ticket_status")
    )

    event_statuses = latest_events.select(
        F.col("ticket_id").alias("event_ticket_id"),
        "latest_status",
        "latest_event_id",
        "latest_changed_at",
    )

    comparison = ticket_statuses.join(
        event_statuses,
        ticket_statuses.original_ticket_id == event_statuses.event_ticket_id,
        "full_outer",
    )

    return comparison.withColumn(
        "validation_result",
        F.when(F.col("original_ticket_id").isNull(), "MISSING_TICKET")
        .when(F.col("event_ticket_id").isNull(), "MISSING_HISTORY")
        .when(F.col("ticket_status") == F.col("latest_status"), "MATCH")
        .otherwise("STATUS_MISMATCH"),
    )


def validate_latest_events(latest, expected_count):
    stats = latest.agg(
        F.count("*").alias("total"),
        F.countDistinct("ticket_id").alias("unique_tickets"),
    ).first()
    if stats.total != expected_count or stats.total != stats.unique_tickets:
        raise ValueError("Expected one latest event per ticket in the history")
    print("Unique latest tickets:", stats.total)


def validate_status_consistency(comparison, ticket_count):
    # At most four categories are returned to the driver.
    counts = dict(comparison.groupBy("validation_result").count().collect())
    print("Status comparison:", counts)
    if counts != {"MATCH": ticket_count}:
        comparison.filter(F.col("validation_result") != "MATCH").show(
            20, truncate=False
        )
        raise ValueError("Ticket status inconsistencies detected")
    print("Ticket status consistency validation passed.")


def build_status_report(spark, tickets, ticket_count, inspect):
    events = read_csv(spark, STATUS_EVENTS_PATH, STATUS_EVENT_SCHEMA).cache()
    history_count = validate_status_events(events)
    ranked = rank_status_events(events)
    latest = get_latest_status_events(ranked).cache()
    validate_latest_events(latest, history_count)
    comparison = compare_ticket_statuses(tickets, latest)
    validate_status_consistency(comparison, ticket_count)
    if inspect:
        events.groupBy("new_status").count().orderBy("new_status").show()
        events.groupBy("ticket_id", "changed_at").count().filter(
            F.col("count") > 1
        ).show()
        ranked.orderBy("ticket_id", "position").show(20, truncate=False)
        latest.orderBy("ticket_id").show(15, truncate=False)
        latest.groupBy("latest_status").count().orderBy("latest_status").show()
        comparison.orderBy("original_ticket_id").show(15, truncate=False)
    events.unpersist()
    return latest


def write_analytics_report(df, report_name):
    output_path = ANALYTICS_OUTPUT_DIR / report_name

    (
        df.write.mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    print(f"Successfully written: {report_name}")


def validate_stored_report(spark, original_df, report_name):
    output_path = ANALYTICS_OUTPUT_DIR / report_name

    stored_df = spark.read.parquet(str(output_path))

    original_count = original_df.count()
    stored_count = stored_df.count()

    if original_count != stored_count:
        raise ValueError(f"{report_name}: Record count mismatch")

    if original_df.dtypes != stored_df.dtypes:
        raise ValueError(f"{report_name}: Column or data type mismatch")

    # Compare both ways, preserving duplicates and ignoring row order.
    if not original_df.exceptAll(stored_df).isEmpty():
        raise ValueError(f"{report_name}: Missing or changed rows in storage")
    if not stored_df.exceptAll(original_df).isEmpty():
        raise ValueError(f"{report_name}: Unexpected rows in storage")

    print(f"{report_name}: {stored_count} records validated")


def run_reports(spark, inspect=False):
    tickets, users = read_inputs(spark)
    tickets.cache()
    ticket_count = validate_analytics_tickets(tickets)
    if inspect:
        tickets.printSchema()
        profile_analytics_tickets(tickets)

    active = tickets.filter(~F.col("is_deleted"))
    rankings, top_agents = build_agent_reports(active, users, inspect)
    workload = build_workload_report(active, inspect)
    latest = build_status_report(spark, tickets, ticket_count, inspect)
    tickets.unpersist()

    reports = {
        "agent_rankings": rankings,
        "top_agents": top_agents,
        "department_workload": workload,
        "latest_ticket_status": latest,
    }
    for name, report in reports.items():
        write_analytics_report(report, name)
        validate_stored_report(spark, report, name)
    rankings.unpersist()
    workload.unpersist()
    latest.unpersist()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--inspect", action="store_true", help="Show sample rows and distributions"
    )
    args = parser.parse_args()
    spark = (
        SparkSession.builder.appName("Helpdesk Window Analytics")
        .master("local[4]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "Asia/Kolkata")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        run_reports(spark, inspect=args.inspect)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
