# Χρύσα Ριζεάκου 
# p3312416

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count
from pyspark.sql import functions as F

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Race Analysis") \
    .getOrCreate()

# Load tables from Parquet
race_dim = spark.read.parquet("output/race_dim")
date_dim = spark.read.parquet("output/date_dim")
fact_table = spark.read.parquet("output/fact_table")

# Join fact table with dimensions to get necessary data
race_country_year = fact_table \
    .join(race_dim, "raceID") \
    .join(date_dim, "raceDate") \
    .select("raceCountry", "year", "raceID") \
    .distinct()  # Ensure unique races are considered

# Group by country and year, and count the number of races
report = race_country_year.groupBy("raceCountry", "year") \
    .agg(count("raceID").alias("numRaces")) \
    .orderBy("raceCountry", "year")

# Show the result
report.show(truncate=False)

# Save the report to a CSV file
report.write.mode("overwrite").csv("output/2.2.1_report_country_year_races", header=True)

shared_dir = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/BigDataProj/output"
# Save each table as a CSV file to the shared directory
report.write.mode("overwrite").csv(f"{shared_dir}/2.2.1_report_country_year_races", header=True)

print("Report saved successfully to 'output/2.2.1_report_country_year_races'")
