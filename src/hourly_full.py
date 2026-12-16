from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("B142-Hourly")
         .master("local[2]").config("spark.driver.memory", "4g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

(spark.read.parquet("data/gold/hourly_profile")
 .orderBy("pickup_hour", "taxi_type")
 .show(48, truncate=False))

spark.stop()