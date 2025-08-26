# Χρύσα Ριζεάκου 
# p3312416

from pyspark.sql import SparkSession
from pyspark.sql.functions import count, col

# Initialize Spark session
spark = SparkSession.builder \
    .appName("Race Analysis") \
    .getOrCreate()
    
# Load tables from Parquet
race_dim = spark.read.parquet("output/race_dim")
runner_dim = spark.read.parquet("output/runner_dim")
fact_table = spark.read.parquet("output/fact_table")

# Join the fact table with race_dim and runner_dim to get the required fields
cube_data = (
    fact_table
    .join(race_dim, "raceID")
    .join(runner_dim, "runnerID")
    .select("raceCountry", "raceDistance", "runnerGender", "runnerID")
)

# Perform the cube operation
data_cube = (
    cube_data.cube("raceCountry", "raceDistance", "runnerGender")
    .agg({"runnerID": "count"})  # Count the number of participants
    .withColumnRenamed("count(runnerID)", "participantCount")
)

# Sort the results for better readability
sorted_data_cube = data_cube.orderBy("raceCountry", "raceDistance", "runnerGender")

# Save the cube to a CSV file
sorted_data_cube.write.mode("overwrite").csv("output/2.2.5_report_participations_cube", header=True)

shared_dir = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/BigDataProj/output"
sorted_data_cube.write.mode("overwrite").csv(f"{shared_dir}/2.2.5_report_participations_cube", header=True)

print("Data cube saved successfully to 'output/2.2.5_report_participations_cube'")
