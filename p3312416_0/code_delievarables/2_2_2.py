# Χρύσα Ριζεάκου 
# p3312416

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Race Analysis") \
    .getOrCreate()

# Load tables from Parquet
age_category_dim = spark.read.parquet("output/age_category_dim")
race_dim = spark.read.parquet("output/race_dim")
fact_table = spark.read.parquet("output/fact_table")

# Filter for races with a distance of 50km
fifty_km_races = race_dim.filter(race_dim.raceDistance == "50km")

# Join fact table with relevant dimensions
fifty_km_performance = fact_table \
    .join(fifty_km_races, "raceID") \
    .join(age_category_dim, "ageCategoryCode") \
    .select("ageCategoryCode", "ageCategoryTitle", "finishTime")

# Calculate the average finish time per age category
average_finish_time = fifty_km_performance.groupBy("ageCategoryCode", "ageCategoryTitle") \
    .agg(avg("finishTime").alias("averageFinishTime")) \
    .orderBy("ageCategoryCode")  # Sort by age category code

# Show the result
average_finish_time.show(truncate=False)

# Save the report to a CSV file
average_finish_time.write.mode("overwrite").csv("output/2.2.2_report_age_category_avg_time", header=True)

shared_dir = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/BigDataProj/output"
average_finish_time.write.mode("overwrite").csv(f"{shared_dir}/2.2.2_report_age_category_avg_time", header=True)

print("Report saved successfully to 'output/2.2.2_report_age_category_avg_time'")
