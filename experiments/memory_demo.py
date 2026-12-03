import sys

# Approach 1: Store all numbers in a list
numbers = list(range(100_000))

print("List elements:", len(numbers))
print("List object size:", sys.getsizeof(numbers), "bytes")
print("Single integer size:", sys.getsizeof(numbers[0]), "bytes")

print("-------------------------")

# Approach 2: Generate numbers when needed
numbers_range = range(100_000)

print("Range elements:", len(numbers_range))
print("Range object size:", sys.getsizeof(numbers_range), "bytes")

print("-------------------------")

print("Sum using list:", sum(numbers))
print("Sum using range:", sum(numbers_range))



number = 10

print(sys.getsizeof(number))