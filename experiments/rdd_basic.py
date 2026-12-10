from pyspark.sql import SparkSession

spark=(
    SparkSession.builder.appName("RDDbasics").master("local[4]").getOrCreate()
)
sc=spark.sparkContext

sc.setLogLevel("Error")

# numbers = [10, 20, 30, 40, 50, 60, 70, 80]

# default_rdd=sc.parallelize(numbers)

# custom_rdd=sc.parallelize(numbers,4)

# print("Spark version : ", spark.version)
# print("DEfault parallelism : ", sc.defaultParallelism)
# print("Default rdd partitions : " , default_rdd.getNumPartitions())
# print("Custome rdd partitions : " , custom_rdd.getNumPartitions())
# print("Default partition data : " , default_rdd.glom().collect())
# print("custom partition data : " , custom_rdd.glom().collect())
# print("Total elemenst : " , custom_rdd.count())

rdd = sc.parallelize([1, 2, 3, 4])

result = (
    rdd
    .flatMap(lambda x: [x, x * 10])
    .filter(lambda x: x > 5)
)

print(result.collect())

spark.stop()