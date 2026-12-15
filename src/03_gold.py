from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("B142-Gold")
         .master("local[2]")
         .config("spark.driver.memory", "8g")
         .config("spark.sql.files.maxPartitionBytes", "32m")
         .config("spark.sql.shuffle.partitions", "16")
         .config("spark.sql.session.timeZone", "America/New_York").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

spark.read.parquet("data/silver").createOrReplaceTempView("trips")

def save(name, sql):
    df = spark.sql(sql)
    df.coalesce(1).write.mode("overwrite").parquet(f"data/gold/{name}")
    print(f"\n== {name} ==")
    df.show(10, truncate=False)

save("zone_revenue", """
SELECT pu_borough, pu_zone,
       count(*)                                             AS trips,
       round(percentile_approx(revenue_per_minute, 0.5), 3) AS rev_per_min,
       round(avg(total_amount), 2)                          AS avg_fare
FROM trips
WHERE pu_zone IS NOT NULL AND pu_borough NOT IN ('N/A', 'Unknown')
GROUP BY pu_borough, pu_zone
HAVING count(*) >= 10000
ORDER BY rev_per_min DESC
""")

save("zone_rank", """
WITH z AS (
  SELECT pu_borough, pu_zone, count(*) AS trips,
         percentile_approx(revenue_per_minute, 0.5) AS rev_per_min
  FROM trips
  WHERE pu_zone IS NOT NULL AND pu_borough NOT IN ('N/A', 'Unknown')
  GROUP BY pu_borough, pu_zone
  HAVING count(*) >= 10000
)
SELECT pu_borough, pu_zone, trips, round(rev_per_min, 3) AS rev_per_min,
       rank() OVER (PARTITION BY pu_borough ORDER BY rev_per_min DESC) AS borough_rank
FROM z
QUALIFY borough_rank <= 3
""")

save("revenue_stats", """
SELECT taxi_type,
       count(*)                                              AS trips,
       round(avg(revenue_per_minute), 3)                     AS mean,
       round(stddev(revenue_per_minute), 3)                  AS sd,
       round(percentile_approx(revenue_per_minute, 0.25), 3) AS p25,
       round(percentile_approx(revenue_per_minute, 0.50), 3) AS median,
       round(percentile_approx(revenue_per_minute, 0.75), 3) AS p75
FROM trips GROUP BY taxi_type
""")

save("hourly_profile", """
SELECT pickup_hour, taxi_type, count(*) AS trips,
       round(avg(revenue_per_minute), 3) AS rev_per_min
FROM trips GROUP BY pickup_hour, taxi_type ORDER BY pickup_hour, taxi_type
""")

save("fee_impact", """
SELECT pu_borough,
       round(avg(CASE WHEN year = 2024 THEN total_amount END), 2) AS fare_2024,
       round(avg(CASE WHEN year = 2025 THEN total_amount END), 2) AS fare_2025,
       round(100 * (avg(CASE WHEN year = 2025 THEN total_amount END)
                  / avg(CASE WHEN year = 2024 THEN total_amount END) - 1), 1) AS pct_change,
       count(CASE WHEN year = 2024 THEN 1 END) AS trips_2024,
       count(CASE WHEN year = 2025 THEN 1 END) AS trips_2025
FROM trips
WHERE pu_borough IS NOT NULL AND pu_borough NOT IN ('N/A', 'Unknown')
GROUP BY pu_borough ORDER BY pu_borough
""")

spark.stop()