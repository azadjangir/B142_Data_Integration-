import os
from pyspark.sql import SparkSession, functions as F

RAW = "sample" if os.environ.get("B142_MODE") == "sample" else "data/raw"

spark = (SparkSession.builder.appName("B142-Bronze")
         .master("local[4]")
         .config("spark.driver.memory", "8g")
         .config("spark.sql.files.maxPartitionBytes", "32m")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.session.timeZone", "America/New_York").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# mergeSchema reconciles files whose columns differ across years.
yellow = (spark.read.option("mergeSchema", True)
          .parquet(f"{RAW}/yellow_tripdata_*.parquet")
          .withColumnRenamed("tpep_pickup_datetime", "pickup_ts")
          .withColumnRenamed("tpep_dropoff_datetime", "dropoff_ts")
          .withColumn("taxi_type", F.lit("yellow")))

green = (spark.read.option("mergeSchema", True)
         .parquet(f"{RAW}/green_tripdata_*.parquet")
         .withColumnRenamed("lpep_pickup_datetime", "pickup_ts")
         .withColumnRenamed("lpep_dropoff_datetime", "dropoff_ts")
         .withColumn("taxi_type", F.lit("green")))

# allowMissingColumns fills absent columns with nulls.
trips = yellow.unionByName(green, allowMissingColumns=True)

trips = (trips.withColumn("year", F.year("pickup_ts"))
              .withColumn("month", F.month("pickup_ts"))
              .filter("year in (2024, 2025)"))

trips.write.mode("overwrite").partitionBy("year", "month").parquet("data/bronze")

out = spark.read.parquet("data/bronze")
print("rows:", out.count(), " cols:", len(out.columns))
out.printSchema()
spark.stop()