from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("RddtextFile").master("local[4]").getOrCreate()

sc=spark.sparkContext

sc.setLogLevel("ERROR")

file_path="data/raw/tickets.csv"

default_rdd=sc.textFile(file_path)

custom_rdd=sc.textFile(file_path,minPartitions=4)

print("Default parallelism:", sc.defaultParallelism)

print("Default partitions:", default_rdd.getNumPartitions())

print("Custom partitions:", custom_rdd.getNumPartitions())

print("First record:", custom_rdd.first())

print("First record type:", type(custom_rdd.first()))

print("First three records:", custom_rdd.take(3))

print("Total records:", custom_rdd.count())

#print("Partition distribution:", custom_rdd.glom().collect())

spark.stop()