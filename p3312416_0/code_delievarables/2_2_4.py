# Χρύσα Ριζεάκου 
# p3312416

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Race Analysis") \
    .getOrCreate()

# Load tables from Parquet
race_dim = spark.read.parquet("output/race_dim")
fact_table = spark.read.parquet("output/fact_table")

# Join fact table with race dimension to get race details
race_performance = fact_table \
    .join(race_dim, "raceID") \
    .select("raceDistance", "raceName", "averageSpeed")

# Calculate average speed per race
average_speed_per_race = race_performance.groupBy("raceDistance", "raceName") \
    .agg(avg("averageSpeed").alias("averageSpeed")) \
    .orderBy("raceDistance", "averageSpeed", ascending=[True, False])

# Identify the fastest race for each distance
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

window_spec = Window.partitionBy("raceDistance").orderBy(col("averageSpeed").desc())

fastest_races = average_speed_per_race.withColumn("rank", row_number().over(window_spec)) \
    .filter(col("rank") == 1) \
    .select("raceDistance", "raceName", "averageSpeed")

fastest_races.show(truncate=False)

# Save the report to a CSV file
fastest_races.write.mode("overwrite").csv("output/2.2.4_report_fastest_race_per_distance", header=True)

shared_dir = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/BigDataProj/output"
fastest_races.write.mode("overwrite").csv(f"{shared_dir}/2.2.4_report_fastest_race_per_distance", header=True)

print("Report saved successfully to 'output/2.2.4_report_fastest_race_per_distance'")
