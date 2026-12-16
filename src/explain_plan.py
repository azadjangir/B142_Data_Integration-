from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("B142-Explain")
         .master("local[2]").config("spark.driver.memory", "4g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

zones = (spark.read.csv("data/raw/taxi_zone_lookup.csv", header=True)
         .selectExpr("cast(LocationID as int) as PULocationID", "Borough AS pu_borough"))

plan = (spark.read.parquet("data/silver")
        .filter("trip_distance > 0 AND total_amount > 0 AND year = 2025")
        .drop("pu_borough", "pu_zone")
        .join(zones, "PULocationID"))

plan.explain("formatted")
spark.stop()
