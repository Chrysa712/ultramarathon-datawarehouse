# Χρύσα Ριζεάκου 
# p3312416

from pyspark.sql import SparkSession
from pyspark.sql.functions import countDistinct

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Race Analysis") \
    .getOrCreate()

# Load tables from Parquet
runner_dim = spark.read.parquet("output/runner_dim")
date_dim = spark.read.parquet("output/date_dim")
fact_table = spark.read.parquet("output/fact_table")

# Filter for Greek runners (runnerCountry == 'GRE')
greek_runners = runner_dim.filter(runner_dim.runnerCountry == "GRE")

# Join fact table with Greek runners and date dimension
greek_participation = fact_table \
    .join(greek_runners, "runnerID") \
    .join(date_dim, "raceDate") \
    .select("year", "runnerID")

# Group by year and count distinct runners
greek_runners_per_year = greek_participation.groupBy("year") \
    .agg(countDistinct("runnerID").alias("numGreekRunners")) \
    .orderBy("year")

# Show the result
greek_runners_per_year.show(truncate=False)

# Save the report to a CSV file
greek_runners_per_year.write.mode("overwrite").csv("output/2.2.3_report_greek_runners_per_year", header=True)

shared_dir = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/BigDataProj/output"
greek_runners_per_year.write.mode("overwrite").csv(f"{shared_dir}/2.2.3_report_greek_runners_per_year", header=True)

print("Report saved successfully to 'output/2.2.3_report_greek_runners_per_year'")
