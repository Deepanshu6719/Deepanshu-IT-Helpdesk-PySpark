from pyspark.sql import SparkSession

spark=SparkSession.builder.appName("FilterDemo").master("local[*]").getOrCreate()

sc=spark.sparkContext
sc.setLogLevel("ERROR")

# numbers=sc.parallelize(range(1,13),4)

# filtered=numbers.filter(lambda x : x>7)

# print("original : ", numbers.collect())
# print("filtered : ", filtered.collect())

# print("Original partitions:", numbers.glom().collect())
# print("Filtered partitions:", filtered.glom().collect())

# print("Original partition count:", numbers.getNumPartitions())
# print("Filtered partition count:", filtered.getNumPartitions())

# lines=sc.parallelize(["Laptop Issue",
#     "",
#     "Network Outage",
#     "   ",
#     "Password Reset"])

# cleaned=lines.filter(lambda line : bool(line.strip()))

# print("cleaned lines : ", cleaned.collect())

# result=(numbers.map(lambda x : x**2).filter(lambda x : x%2==0))

# print("even numbers : ",result.collect())

# rdd = sc.parallelize([1, 2, 3, 4, 5])

# result = rdd.filter(lambda x: x * 2)

# print(result.collect())

rdd = sc.parallelize([None, 0, False, "", 10, 20])

print(rdd.filter(lambda x: x).take(3))

print(rdd.filter(lambda x: x is not None).take(3))

spark.stop()