from pyspark.sql import SparkSession
from pyspark.sql.functions import col, upper

spark = (
    SparkSession.builder.appName("HelpDeskAnalytics")
    .master("local[4]")
    .config("spark.driver.memory", "2g")
    .getOrCreate()
)

data = [
    (101, "IT", "high", "open"),
    (102, "Network", "medium", "resolved"),
    (103, "Hardware", "low", "open"),
    (104, "Network", "high", "resolved"),
    (105, "IT", "medium", "closed"),
    (106, "Hardware", "high", "resolved"),
]

columns = [
    "ticket_id",
    "department",
    "priority",
    "status",
]

tickets = spark.createDataFrame(data, columns)

# # Transformation 1
# print("Resolved tickets:")
# tickets.filter(
#     col("status") == "resolved"
# ).show()

# # Transformation 2
# print("Selected columns:")
# tickets.select(
#     "ticket_id", "department"
# ).show()

# # Transformation 3
# print("High priority indicator:")
# tickets.withColumn(
#     "is_high_priority",
#     col("priority") == "high"
# ).show()

# # Transformation 4
# print("Without priority:")
# tickets.drop("priority").show()

# # Transformation 5
# print("Sorted tickets:")
# tickets.orderBy(
#     col("ticket_id").desc()
# ).show()

# # Transformation 6
# print("Department counts:")
# tickets.groupBy(
#     "department"
# ).count().show()

# # Chained transformations
# print("Resolved high-priority tickets:")
# result = (
#     tickets
#     .filter(col("status") == "resolved")
#     .filter(col("priority") == "high")
#     .select("ticket_id", "department")
#     .orderBy(col("ticket_id").desc())
# )

# result.show()

# print("Original DataFrame:")
# tickets.show()
# result = tickets.filter(col("priority") == "high").select("ticket_id", "status")
# result.explain(extended=True)
# rs=result.show()
# print(rs.count())

# print("----- ACTIONS -----")

# print("\n1. Show")
# show_result = tickets.show(2)
# print("Return value:", show_result)
# print("Return type:", type(show_result))

# print("\n2. Count")
# count_result = tickets.count()
# print("Return value:", count_result)
# print("Return type:", type(count_result))

# print("\n3. Collect")
# collect_result = tickets.collect()
# print("Return value:", collect_result)
# print("Return type:", type(collect_result))
# print("Element type:", type(collect_result[0]))

# print("\n4. Take")
# take_result = tickets.take(2)
# print("Return value:", take_result)
# print("Return type:", type(take_result))

# print("\n5. First")
# first_result = tickets.first()
# print("Return value:", first_result)
# print("Return type:", type(first_result))

# print("\n6. Metadata")
# tickets.printSchema()
# print(tickets.columns)
# print(tickets.dtypes)


# print("\nDefining transformation 1")

# resolved = tickets.filter(
#     col("status") == "resolved"
# )

# print("\nDefining transformation 2")

# high_priority = resolved.filter(
#     col("priority") == "high"
# )

# print("\nDefining transformation 3")

# result = high_priority.select(
#     "ticket_id", "department"
# )

# print("\nExecution plan:")

# result.explain(extended=True)

# print("\nTriggering action:")

# result.show()

# print("\nOriginal DataFrame:")

# tickets.show()


print("\n----- NARROW TRANSFORMATION -----")

narrow_result = (
    tickets
    .filter(col("status") == "resolved")
    .select("ticket_id", "department")
)

narrow_result.explain()
narrow_result.show()

print("\n----- WIDE TRANSFORMATION -----")

wide_result = tickets.groupBy("department").count()

wide_result.explain()
wide_result.show()



print("\nSpark UI:", spark.sparkContext.uiWebUrl)

input("\nPress Enter after inspecting Spark UI...")

spark.stop()
