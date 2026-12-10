from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("RDDMAPDEMO").master("local[*]").getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("ERROR")

# numbers = sc.parallelize([1, 2, 3, 4, 5, 6], 3)

# squared = numbers.map(lambda x: x**2)

# print("Original RDD:", numbers.collect())
# print("Squared RDD:", squared.collect())

# print("Original count:", numbers.count())
# print("Squared count:", squared.count())

# print("Original partitions:", numbers.glom().collect())
# print("Squared partitions:", squared.glom().collect())

# categories = sc.parallelize(["Laptop Issue", "Network Outage", "Password Reset"])

# words = categories.map(lambda x: x.split())

# print("Split categories:", words.collect())
# print("Element count:", words.count())


# def parse_ticket(line):
#     fields = line.split(",")
#     return {"id": int(fields[0]), "status": fields[1], "category": fields[2]}


# raw_tickets = sc.textFile("data/raw/sample_tickets.txt")

# parsed_tickets = raw_tickets.map(parse_ticket)

# statuses = parsed_tickets.map(lambda ticket: ticket["status"])
# category=parsed_tickets.map(lambda ticket:ticket["category"])
# print("Parsed tickets:", parsed_tickets.take(3))
# print("Ticket statuses:", statuses.take(5))
# print(category.take(5))


def tuple_ticket(line):
    fields = line.split(",")
    return {"id": int(fields[0]),
            "status": fields[1],
            "category": fields[2]}


rdd = sc.parallelize(
    ["1,open,Laptop Issue", "2,resolved,Network Outage", "3,closed,VPN Issue"]
)
tickets = rdd.map(tuple_ticket)
status = tickets.filter(lambda ticket: ticket["status"] == "open").map(
    lambda ticket: ticket["id"]
)
print(status.collect())
spark.stop()
