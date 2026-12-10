import time

from pyspark import StorageLevel
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("RDD Caching Performance")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("ERROR")

tickets = sc.parallelize(range(1, 1_000_001), 8)

resolved_tickets = tickets.filter(
    lambda ticket_id: ticket_id % 2 == 0
)

resolution_durations = resolved_tickets.map(
    lambda ticket_id: (ticket_id % 120) + 1
)

print("Warming up Spark...")

resolution_durations.count()

print("\nExperiment 1: Without Caching")

for i in range(1, 4):

    start_time = time.perf_counter()

    result = resolution_durations.count()

    end_time = time.perf_counter()

    execution_time = end_time - start_time

    print(
        f"Action {i} | Count: {result} | "
        f"Execution Time: {execution_time:.4f} seconds"
    )

print("\nExperiment 2: With Caching (MEMORY_ONLY)")

resolution_durations.cache()

for i in range(1, 4):

    start_time = time.perf_counter()

    result = resolution_durations.count()

    end_time = time.perf_counter()

    execution_time = end_time - start_time

    print(
        f"Action {i} | Count: {result} | "
        f"Execution Time: {execution_time:.4f} seconds"
    )

print(resolution_durations.toDebugString().decode())

resolution_durations.unpersist(blocking=True)

print("\nExperiment 3: With Persistence (DISK_ONLY)")

resolution_durations.persist(StorageLevel.DISK_ONLY)

for i in range(1, 4):

    start_time = time.perf_counter()

    result = resolution_durations.count()

    end_time = time.perf_counter()

    execution_time = end_time - start_time

    print(
        f"Action {i} | Count: {result} | "
        f"Execution Time: {execution_time:.4f} seconds"
    )

print(resolution_durations.toDebugString().decode())

resolution_durations.unpersist(blocking=True)
print("Total records:", resolution_durations.count())

print("Minimum duration:", resolution_durations.min())

print("Maximum duration:", resolution_durations.max())

print(
    "Distinct durations:",
    resolution_durations.distinct().count()
)
output_durations = resolution_durations.coalesce(2)

print("Original partitions:", resolution_durations.getNumPartitions())
print("Output partitions:", output_durations.getNumPartitions())
print("Original records:", resolution_durations.count())
print("Output records:", output_durations.count())
department_names = sc.broadcast({1: "IT", 2: "Network"})

# Each record contains (ticket_id, department_id).
tickets = sc.parallelize([(101, 2), (102, 1), (103, 2)], 2)

enriched_tickets = tickets.map(
    lambda ticket: (ticket[0], department_names.value[ticket[1]])
)

print(enriched_tickets.take(3))
# Each ticket contains (ticket_id, department_id).
tickets_to_check = sc.parallelize(
    [(101, 2), (102, 99), (103, 1), (104, 99)],
    2,
)

invalid_ticket_count = sc.accumulator(0)

def check_department(ticket):
    ticket_id, department_id = ticket
    if department_id not in department_names.value:
        invalid_ticket_count.add(1)

tickets_to_check.foreach(check_department)
print("Tickets with an unknown department:", invalid_ticket_count.value)

spark.stop()
