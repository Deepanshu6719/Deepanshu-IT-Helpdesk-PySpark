from pyspark.sql import SparkSession

spark=SparkSession.builder.appName("FlatMap").master("local[*]").getOrCreate()

sc=spark.sparkContext

sc.setLogLevel("ERROR")

# categories = sc.parallelize([
#     "Laptop Issue",
#     "Network Outage",
#     "Password Reset"
# ], 3)

# mapped = categories.map(lambda x: x.split())

# flattened = categories.flatMap(lambda x: x.split())

# print("Map result:", mapped.collect())
# print("Map count:", mapped.count())

# print("FlatMap result:", flattened.collect())
# print("FlatMap count:", flattened.count())

# print("Original partitions:", categories.glom().collect())
# print("FlatMap partitions:", flattened.glom().collect())

# numbers = sc.parallelize([1, 2, 3, 4], 2)

# expanded = numbers.flatMap(lambda x: [x, x * 10])

# print("Expanded:", expanded.collect())

descriptions = sc.parallelize([
    "Laptop screen not working",
    "Network connection failed",
    "VPN connection failed",
    "Laptop battery issue",
    "Password reset failed"
])

# stop_words = {"the", "is", "a", "an"}

# words = (
#     descriptions
#     .map(lambda line: line.lower())
#     .flatMap(lambda line: line.split())
#     .filter(lambda word: word not in stop_words)
# )

# print("Important words:", words.take(20))
# print("Total words:", words.count())
rdd = sc.parallelize(["issue", "is", "i", "vpn"])

print(rdd.filter(lambda x: x not in "issue").collect())

print(rdd.filter(lambda x: x != "issue").collect())

print(rdd.filter(lambda x: x not in {"issue", "vpn"}).collect())
spark.stop()