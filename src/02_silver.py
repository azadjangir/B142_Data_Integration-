import os
from pyspark.sql import SparkSession

RAW = "sample" if os.environ.get("B142_MODE") == "sample" else "data/raw"

spark = (SparkSession.builder.appName("B142-Silver")
         .master("local[2]")
         .config("spark.driver.memory", "8g")
         .config("spark.sql.files.maxPartitionBytes", "32m")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.maxConcurrentOutputFileWriters", "4")
         .config("spark.sql.session.timeZone", "America/New_York").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

spark.read.parquet("data/bronze").createOrReplaceTempView("bronze")
spark.read.csv(f"{RAW}/taxi_zone_lookup.csv", header=True).createOrReplaceTempView("zones_raw")

spark.sql("""
CREATE OR REPLACE TEMP VIEW zones AS
SELECT cast(LocationID as int) AS PULocationID, Borough AS pu_borough, Zone AS pu_zone
FROM zones_raw
""")

silver = spark.sql("""
WITH timed AS (
  SELECT *, (unix_timestamp(dropoff_ts) - unix_timestamp(pickup_ts)) / 60 AS trip_minutes
  FROM bronze
),
clean AS (
  SELECT * FROM timed
  WHERE trip_distance > 0 AND fare_amount >= 0 AND total_amount > 0
    AND trip_minutes BETWEEN 1 AND 180
)
SELECT c.*,
       c.total_amount / c.trip_minutes AS revenue_per_minute,
       hour(c.pickup_ts)               AS pickup_hour,
       z.pu_borough,
       z.pu_zone
FROM clean c
LEFT JOIN zones z ON c.PULocationID = z.PULocationID
""")

silver.write.mode("overwrite").partitionBy("year", "month").parquet("data/silver")
print("SILVER ROWS:", spark.read.parquet("data/silver").count())
spark.stop()