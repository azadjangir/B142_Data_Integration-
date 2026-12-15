from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("check").master("local[4]")
         .config("spark.driver.memory", "8g").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

df = spark.read.parquet("data/bronze")
print("ROWS:", df.count())
print("COLS:", len(df.columns))
print("airport variants:", [c for c in df.columns if "irport" in c])
print("by year:")
df.groupBy("year").count().orderBy("year").show()
spark.stop()