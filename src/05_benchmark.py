import time
from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder.appName("B142-Benchmark")
         .master("local[2]")
         .config("spark.driver.memory", "8g")
         .config("spark.sql.files.maxPartitionBytes", "32m")
         .config("spark.sql.shuffle.partitions", "16").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

def timed(label, fn):
    t = time.perf_counter(); fn()
    print(f"{label:28s} {time.perf_counter()-t:7.2f}s")

# 1 - storage format, on one month so the CSV stays a particular size
one_month = spark.read.parquet("data/silver/year=2024/month=6")
one_month.write.mode("overwrite").option("header", True).csv("data/bench_csv")
one_month.write.mode("overwrite").parquet("data/bench_pq")
timed("CSV read",     lambda: spark.read.csv("data/bench_csv", header=True).count())
timed("Parquet read", lambda: spark.read.parquet("data/bench_pq").count())

# 2 - partition pruning, on the full partitioned dataset
sub = spark.read.parquet("data/silver").filter("year = 2024 AND month <= 3")
sub.write.mode("overwrite").partitionBy("month").parquet("data/bench_part")
sub.write.mode("overwrite").parquet("data/bench_flat")
timed("Filter, unpartitioned", lambda: spark.read.parquet("data/bench_flat").filter("month = 2").count())
timed("Filter, partitioned",   lambda: spark.read.parquet("data/bench_part").filter("month = 2").count())

# 3 - join strategy (-1 disables auto-broadcast)
zones = spark.read.csv("data/raw/taxi_zone_lookup.csv", header=True) \
             .selectExpr("cast(LocationID as int) as PULocationID")
trips = spark.read.parquet("data/silver").drop("pu_zone", "pu_borough")

spark.conf.set("spark.sql.autoBroadcastJoinThreshold", -1)
timed("Join, shuffle",   lambda: trips.join(zones, "PULocationID").count())
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", 10485760)
timed("Join, broadcast", lambda: trips.join(F.broadcast(zones), "PULocationID").count())

spark.stop()