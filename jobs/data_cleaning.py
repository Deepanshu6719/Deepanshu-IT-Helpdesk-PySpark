from pyspark.sql import SparkSession, functions as F

from jobs.dataframe_ticket_report import (
    BASE_DIR,
    ticket_schema,
    read_csv,
)

DIRTY_DATA_DIR = BASE_DIR / "data" / "dirty"
CLEANING_OUTPUT_DIR = (
    BASE_DIR / "data" / "processed" / "module5"
)
VALID_PRIORITIES = ["low", "medium", "high", "urgent"]
VALID_STATUSES = ["open", "under_review", "in_progress", "resolved", "closed"]

user_schema = """
    id INT,
    email STRING,
    department_id INT,
    is_active BOOLEAN,
    created_at TIMESTAMP
"""


def profile_nulls(df):
    df.agg(
        *[
            F.count(F.when(F.col(column).isNull(), 1)).alias(column)
            for column in df.columns
        ]
    ).show(vertical=True)


def profile_duplicates(tickets, users):
    print("\n----- TICKET DUPLICATES -----")
    tickets.agg(
        F.count("*").alias("total_tickets"),
        F.countDistinct(F.struct("*")).alias("distinct_ticket_rows"),
        F.countDistinct("id").alias("distinct_ticket_ids"),
    ).show(vertical=True)

    print("\n----- USER DUPLICATES -----")
    users.agg(
        F.count("*").alias("total_users"),
        F.countDistinct(F.struct("*")).alias("distinct_user_rows"),
        F.countDistinct("email").alias("distinct_original_emails"),
        F.countDistinct(F.lower(F.trim("email"))).alias("distinct_normalized_emails"),
    ).show(vertical=True)


def invalid_priority(priority):
    return priority.isNull() | ~priority.isin(VALID_PRIORITIES)


def invalid_timestamp():
    return (
        F.col("created_at").isNull()
        | F.col("updated_at").isNull()
        | (F.col("updated_at") < F.col("created_at"))
    )


def profile_ticket_quality(tickets):
    normalized_priority = F.lower(F.trim(F.col("priority")))

    print("\n----- TICKET QUALITY PROFILE -----")

    tickets.agg(
        F.count(
            F.when(
                F.col("status") != F.lower(F.col("status")),
                1,
            )
        ).alias("inconsistent_status"),
        F.count(
            F.when(
                F.col("priority") != F.trim(F.col("priority")),
                1,
            )
        ).alias("priority_whitespace"),
        F.count(
            F.when(
                invalid_priority(normalized_priority),
                1,
            )
        ).alias("invalid_priority"),
        F.count(
            F.when(
                invalid_timestamp(),
                1,
            )
        ).alias("invalid_timestamp"),
    ).show(vertical=True)


def profile_category_references(spark, tickets):
    categories = (
        spark.read.option("header", True)
        .csv(str(DIRTY_DATA_DIR / "categories.csv"))
        .select(F.col("id").cast("int").alias("category_id"))
    )

    invalid_categories = tickets.filter(F.col("category_id").isNotNull()).join(
        categories,
        on="category_id",
        how="left_anti",
    )

    print("\n----- INVALID CATEGORY REFERENCES -----")

    print("Invalid category references:", invalid_categories.count())

    invalid_categories.select(
        "id",
        "title",
        "category_id",
    ).show(5, truncate=False)


def deduplicate_tickets(tickets):
    original_count = tickets.count()

    unique_tickets = tickets.dropDuplicates().cache()

    unique_count = unique_tickets.count()

    duplicates_removed = original_count - unique_count

    print("\n----- TICKET DEDUPLICATION -----")
    print("Original records:", original_count)
    print("Unique records:", unique_count)
    print("Duplicates removed:", duplicates_removed)

    return unique_tickets


def validate_ticket_uniqueness(tickets):
    duplicate_ids = tickets.groupBy("id").count().filter(
        F.col("id").isNull() | (F.col("count") > 1)
    )

    if not duplicate_ids.isEmpty():
        raise ValueError("Null or duplicate ticket IDs remain after exact deduplication")

    print("Ticket ID uniqueness validation passed.")


def deduplicate_users(users):
    normalized_users = users.withColumn("email", F.lower(F.trim(F.col("email"))))

    # A missing email must not disappear in the semi join.
    invalid_keys = normalized_users.filter(
        F.col("id").isNull() | F.col("email").isNull() | (F.col("email") == "")
    )
    if not invalid_keys.isEmpty():
        raise ValueError("User ID and normalized email are required")
    duplicate_ids = normalized_users.groupBy("id").count().filter(F.col("count") > 1)
    if not duplicate_ids.isEmpty():
        raise ValueError("Expected unique user IDs before email deduplication")

    original_users = normalized_users.groupBy("email").agg(F.min("id").alias("id"))

    unique_users = normalized_users.join(
        original_users,
        on=["email", "id"],
        how="left_semi",
    ).cache()

    original_count = users.count()
    unique_count = unique_users.count()

    print("\n----- USER DEDUPLICATION -----")
    print("Original records:", original_count)
    print("Unique records:", unique_count)
    print("Duplicates removed:", original_count - unique_count)

    return unique_users, unique_count


def validate_user_references(tickets, users):
    requester_ids = users.select(F.col("id").alias("requester_id"))

    agent_ids = users.select(F.col("id").alias("assigned_to"))

    missing_requesters = tickets.join(
        requester_ids,
        on="requester_id",
        how="left_anti",
    )

    missing_assigned_users = tickets.filter(F.col("assigned_to").isNotNull()).join(
        agent_ids,
        on="assigned_to",
        how="left_anti",
    )

    requester_count = missing_requesters.count()
    assigned_count = missing_assigned_users.count()

    print("\n----- USER REFERENCE VALIDATION -----")
    print("Missing requesters:", requester_count)
    print("Missing assigned users:", assigned_count)

    if requester_count or assigned_count:
        raise ValueError("Invalid ticket user references")

    print("User reference validation passed.")


def standardize_tickets(tickets):
    return tickets.withColumns(
        {
            "status": F.regexp_replace(
                F.lower(F.trim(F.col("status"))),
                r"\s+",
                "_",
            ),
            "priority": F.lower(F.trim(F.col("priority"))),
            "requested_priority": F.lower(F.trim(F.col("requested_priority"))),
        }
    )


def add_ticket_quality_flags(tickets):
    flagged_tickets = tickets.withColumns(
        {
            "missing_title": (F.col("title").isNull() | (F.trim(F.col("title")) == "")),
            "invalid_priority": invalid_priority(F.col("priority")),
            "invalid_timestamp": invalid_timestamp(),
            "invalid_status": (
                F.col("status").isNull() | ~F.col("status").isin(VALID_STATUSES)
            ),
        }
    )

    return flagged_tickets


def validate_category_relationships(spark, tickets):
    categories = (
        spark.read.option("header", True)
        .csv(str(DIRTY_DATA_DIR / "categories.csv"))
        .select(
            F.col("id").cast("int").alias("reference_category_id"),
            F.col("department_id").cast("int").alias("category_department_id"),
        )
    )

    invalid_keys = categories.groupBy("reference_category_id").count().filter(
        F.col("reference_category_id").isNull() | (F.col("count") > 1)
    )
    if not invalid_keys.isEmpty():
        raise ValueError("Category IDs must be present and unique")

    enriched_tickets = tickets.join(
        F.broadcast(categories),
        tickets.category_id == categories.reference_category_id,
        "left",
    )

    flagged_tickets = enriched_tickets.withColumns(
        {
            "missing_category": F.col("category_id").isNull(),
            "invalid_category": (
                F.col("category_id").isNotNull()
                & F.col("reference_category_id").isNull()
            ),
            "department_mismatch": (
                F.col("department_id").isNotNull()
                & F.col("category_department_id").isNotNull()
                & (F.col("department_id") != F.col("category_department_id"))
            ),
            "department_recovered": (
                F.col("department_id").isNull()
                & F.col("category_department_id").isNotNull()
            ),
        }
    )

    corrected_tickets = flagged_tickets.withColumn(
        "department_id",
        F.coalesce(
            F.col("department_id"),
            F.col("category_department_id"),
        ),
    )

    return corrected_tickets.withColumn(
        "missing_department",
        F.col("department_id").isNull(),
    )


def add_overall_quality_flag(tickets):
    return tickets.withColumn(
        "has_data_issue",
        F.col("missing_title")
        | F.col("invalid_status")
        | F.col("invalid_priority")
        | F.col("invalid_timestamp")
        | F.col("missing_category")
        | F.col("invalid_category")
        | F.col("department_mismatch")
        | F.col("missing_department"),
    )


def separate_tickets(quality_tickets):
    clean_tickets = quality_tickets.filter(~F.col("has_data_issue"))

    flagged_tickets = quality_tickets.filter(F.col("has_data_issue"))

    return clean_tickets, flagged_tickets


def validate_cleaning_results(
    unique_tickets,
    clean_tickets,
    flagged_tickets,
):
    original_count = unique_tickets.count()
    clean_count = clean_tickets.count()
    flagged_count = flagged_tickets.count()

    print("\n----- CLEANING VALIDATION -----")
    print("Unique tickets:", original_count)
    print("Clean tickets:", clean_count)
    print("Flagged tickets:", flagged_count)

    if original_count != clean_count + flagged_count:
        raise ValueError("Ticket counts do not reconcile after cleaning")

    print("Cleaning count validation passed.")
    return clean_count, flagged_count


def write_cleaned_dataset(df, dataset_name):
    output_path = CLEANING_OUTPUT_DIR / dataset_name

    (
        df.write
        .mode("overwrite")
        .option("compression", "snappy")
        .parquet(str(output_path))
    )

    print(f"Successfully written: {dataset_name}")


def validate_stored_dataset(spark, original_df, dataset_name, expected_count):
    output_path = CLEANING_OUTPUT_DIR / dataset_name

    stored_df = spark.read.parquet(str(output_path))

    stored_count = stored_df.count()

    if expected_count != stored_count:
        raise ValueError(
            f"Record count mismatch for {dataset_name}"
        )

    if original_df.dtypes != stored_df.dtypes:
        raise ValueError(
            f"Schema mismatch for {dataset_name}"
        )

    print(f"{dataset_name}: {stored_count} records validated")
    return stored_df


def validate_stored_ticket_ids(unique_tickets, clean, flagged):
    expected = unique_tickets.select("id")
    actual = clean.select("id").unionByName(flagged.select("id"))

    if (
        not expected.exceptAll(actual).isEmpty()
        or not actual.exceptAll(expected).isEmpty()
    ):
        raise ValueError("Stored ticket IDs are missing, duplicated or unexpected")

    if not clean.filter(~F.col("has_data_issue").eqNullSafe(False)).isEmpty():
        raise ValueError("Unexpected quality flag in clean_tickets")
    if not flagged.filter(~F.col("has_data_issue").eqNullSafe(True)).isEmpty():
        raise ValueError("Unexpected quality flag in flagged_tickets")

    print("Stored ticket ID and quality flag validation passed.")


def main():
    spark = (
        SparkSession.builder.appName("Helpdesk Data Cleaning")
        .master("local[4]")
        # Keep cached shuffles small for this local training dataset.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        tickets = read_csv(
            spark,
            DIRTY_DATA_DIR / "tickets.csv",
            ticket_schema,
        )

        users = read_csv(
            spark,
            DIRTY_DATA_DIR / "users.csv",
            user_schema,
        )

        print("\n----- TICKET NULL PROFILE -----")
        profile_nulls(tickets)

        print("\n----- USER NULL PROFILE -----")
        profile_nulls(users)

        profile_duplicates(tickets, users)
        profile_ticket_quality(tickets)
        profile_category_references(spark, tickets)
        unique_tickets = deduplicate_tickets(tickets)

        validate_ticket_uniqueness(unique_tickets)

        print("\n----- NULL PROFILE AFTER DEDUPLICATION -----")

        profile_nulls(unique_tickets)
        unique_users, user_count = deduplicate_users(users)

        validate_user_references(
            unique_tickets,
            unique_users,
        )
        standardized_tickets = standardize_tickets(unique_tickets)

        print("\n----- QUALITY AFTER STANDARDIZATION -----")

        profile_ticket_quality(standardized_tickets)

        print("\n----- STANDARDIZED STATUS DISTRIBUTION -----")

        standardized_tickets.groupBy("status").count().show()

        print("\n----- STANDARDIZED PRIORITY DISTRIBUTION -----")

        standardized_tickets.groupBy("priority").count().show()

        annotated_tickets = add_ticket_quality_flags(standardized_tickets)

        enriched_tickets = validate_category_relationships(
            spark,
            annotated_tickets,
        )

        quality_tickets = add_overall_quality_flag(enriched_tickets).cache()

        print("\n----- OVERALL DATA QUALITY -----")

        quality_tickets.groupBy("has_data_issue").count().show()

        print("\n----- FLAGGED TICKET SAMPLES -----")

        quality_tickets.filter(F.col("has_data_issue")).select(
            "id",
            "missing_title",
            "invalid_priority",
            "invalid_status",
            "invalid_timestamp",
            "missing_category",
            "missing_department",
            "invalid_category",
            "department_mismatch",
            "has_data_issue",
        ).show(10, truncate=False)

        clean_tickets, flagged_tickets = separate_tickets(quality_tickets)

        clean_count, flagged_count = validate_cleaning_results(
            unique_tickets,
            clean_tickets,
            flagged_tickets,
        )
        print("\n----- WRITING CLEANED DATASETS -----")

        datasets = {
            "clean_tickets": (clean_tickets, clean_count),
            "flagged_tickets": (flagged_tickets, flagged_count),
            "clean_users": (unique_users, user_count),
        }

        for dataset_name, (df, _) in datasets.items():
            write_cleaned_dataset(df, dataset_name)

        print("\n----- STORED DATA VALIDATION -----")

        stored = {}
        for dataset_name, (df, expected_count) in datasets.items():
            stored[dataset_name] = validate_stored_dataset(
                spark, df, dataset_name, expected_count
            )

        validate_stored_ticket_ids(
            unique_tickets, stored["clean_tickets"], stored["flagged_tickets"]
        )
        quality_tickets.unpersist()
        unique_users.unpersist()
        unique_tickets.unpersist()

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
