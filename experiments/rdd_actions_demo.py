from pyspark.sql import SparkSession
from pyspark import StorageLevel
spark = (
    SparkSession.builder
    .appName("RDDActionsDemo")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("ERROR")

# numbers=sc.parallelize(range(1,13),4)

# collected=numbers.collect()
# counted=numbers.count()

# print("collected : ", collected)
# print("collected type : ", type(collected))

# print("counted : ", counted)
# print("counted type : ", type(counted))

# result=(
#     numbers.map(lambda x:x*2).filter(lambda x:x>10)
# )

# print("Transformed elements:", result.collect())
# print("Transformed count:", result.count())

# collected.append(100)

# print("Modified Python list:", collected)
# print("Original RDD:", numbers.collect())

# empty_rdd=sc.parallelize([],4)

# print("Empty RDD count:", empty_rdd.count())
# print("Empty RDD partitions:", empty_rdd.getNumPartitions())

# mixed_rdd=sc.parallelize([10,None,10,None])

# print("Mixed RDD count:", mixed_rdd.count())

# # Experiment 5: take() and first()

# numbers = sc.parallelize(range(1, 21), 4)

# print("\n--- take() and first() ---")

# print("Partitions:", numbers.glom().collect())

# print("Take 3:", numbers.take(3))
# print("Take 7:", numbers.take(7))
# print("Take 25:", numbers.take(25))
# print("Take 0:", numbers.take(0))

# print("First element:", numbers.first())

# print("First type:", type(numbers.first()))
# print("Take type:", type(numbers.take(1)))


# # Experiment 6: Empty initial partitions

# filtered = numbers.filter(lambda x: x > 15)

# print("\n--- Filtered RDD ---")

# print("Partitions:", filtered.glom().collect())

# print("Take 2:", filtered.take(2))
# print("First element:", filtered.first())


# # Experiment 7: Empty RDD

# empty_rdd = sc.parallelize([], 4)

# print("\n--- Empty RDD ---")

# print("Take 1:", empty_rdd.take(1))
# print("Is empty:", empty_rdd.isEmpty())

# try:
#     print(empty_rdd.first())

# except ValueError as error:
#     print("First error:", error)


# # Experiment 8: Non-empty RDD

# print("Numbers is empty:", numbers.isEmpty())

# # Experiment 9: Basic reduction

# numbers = sc.parallelize([10, 20, 30, 40], 2)

# print("\n--- Basic reduction ---")

# print("Sum:", numbers.reduce(lambda a, b: a + b))

# print("Maximum:", numbers.reduce(max))

# print("Minimum:", numbers.reduce(min))


# # Experiment 10: Effect of partition count

# print("\n--- Reduction and partitions ---")

# for partitions in [1, 2, 4]:
#     rdd = sc.parallelize([10, 20, 30, 40], partitions)

#     print("Partition count:", partitions)
#     print("Partition data:", rdd.glom().collect())

#     print("Addition:", rdd.reduce(lambda a, b: a + b))

#     print("Subtraction:", rdd.reduce(lambda a, b: a - b))


# # Experiment 11: Distributed average

# numbers = sc.parallelize([10, 20, 30, 40], 2)

# total, count = (
#     numbers
#     .map(lambda x: (x, 1))
#     .reduce(
#         lambda a, b: (
#             a[0] + b[0],
#             a[1] + b[1]
#         )
#     )
# )

# print("\n--- Distributed average ---")

# print("Total:", total)
# print("Count:", count)
# print("Average:", total / count)


# # Experiment 12: Empty and single-element RDD

# print("\n--- Edge cases ---")

# single = sc.parallelize([50], 4)

# print("Single element:", single.reduce(lambda a, b: a + b))

# empty = sc.parallelize([], 4)

# try:
#     print(empty.reduce(lambda a, b: a + b))

# except ValueError as error:
#     print("Reduce error:", error)


# tickets = sc.parallelize([
#     ("open", None),
#     ("resolved", None),
#     ("resolved", 0),
#     ("resolved", 10),
#     ("resolved", 20),
#     ("open", None),
# ], 2)

# valid_tickets = tickets.filter(
#     lambda ticket: ticket[0] == "resolved" and ticket[1] is not None
# )
# pairs = valid_tickets.map(lambda ticket: (ticket[1], 1))

# print(pairs.glom().collect())

# total_minutes, ticket_count = pairs.reduce(
#     lambda left, right: (left[0] + right[0], left[1] + right[1])
# )
# print(total_minutes, ticket_count, total_minutes / ticket_count)


# tickets = sc.parallelize([(109, "open"), (103, "resolved")], 2)
# tickets.setName("helpdesk_tickets")

# resolved = tickets.filter(lambda ticket: ticket[1] == "resolved")
# resolved_ids = resolved.map(lambda ticket: ticket[0])
# resolved_ids.setName("resolved_ticket_ids")

# print(resolved_ids.glom().collect())

tickets = sc.parallelize([
    (101, "resolved"),
    (102, "open"),
    (103, "resolved"),
    (104, "open")
], 4)

resolved_ids = tickets.filter(
    lambda ticket: ticket[1] == "resolved"
).map(lambda ticket: ticket[0])

resolved_ids.persist(StorageLevel.DISK_ONLY)
print(resolved_ids.getStorageLevel())
print(resolved_ids.count())

print(resolved_ids.collect())

print(resolved_ids.toDebugString().decode())
spark.stop()