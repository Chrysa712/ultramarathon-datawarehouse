# Χρύσα Ριζεάκου 
# p3312416

from pyspark.sql import SparkSession

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Race Analysis") \
    .getOrCreate()
    
# Load tables from Parquet
race_dim = spark.read.parquet("output/race_dim")
runner_dim = spark.read.parquet("output/runner_dim")
date_dim = spark.read.parquet("output/date_dim")
fact_table = spark.read.parquet("output/fact_table")

# Save each table as a CSV file
race_dim.write.mode("overwrite").csv("output/race_dim.csv", header=True)
runner_dim.write.mode("overwrite").csv("output/runner_dim.csv", header=True)
date_dim.write.mode("overwrite").csv("output/date_dim.csv", header=True)
fact_table.write.mode("overwrite").csv("output/fact_table.csv", header=True)

print("Dimension and fact tables saved successfully as CSV files.")

shared_dir = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/BigDataProj/output"

# Save each table as a CSV file to the shared directory
race_dim.write.mode("overwrite").csv(f"{shared_dir}/race_dim.csv", header=True)
runner_dim.write.mode("overwrite").csv(f"{shared_dir}/runner_dim.csv", header=True)
date_dim.write.mode("overwrite").csv(f"{shared_dir}/date_dim.csv", header=True)
fact_table.write.mode("overwrite").csv(f"{shared_dir}/fact_table.csv", header=True)

print("Dimension and fact tables saved successfully as CSV shared files.")
