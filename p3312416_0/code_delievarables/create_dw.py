# Χρύσα Ριζεάκου 
# p3312416

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DateType, DecimalType
from pyspark.sql.functions import col, first

# Initialize SparkSession
spark = SparkSession.builder \
    .appName("Race Data Warehouse") \
    .getOrCreate()

# Define schema for the raceData.txt
schema = StructType([
    StructField("raceID", IntegerType(), True),
    StructField("raceDate", DateType(), True),
    StructField("raceName", StringType(), True),
    StructField("raceDistance", StringType(), True),
    StructField("raceCountry", StringType(), True),
    StructField("runnerID", IntegerType(), True),
    StructField("runnerBirthYear", IntegerType(), True),
    StructField("runnerGender", StringType(), True),
    StructField("runnerCountry", StringType(), True),
    StructField("ageCategoryCode", StringType(), True),
    StructField("ageCategoryTitle", StringType(), True),
    StructField("performance", StringType(), True),
    StructField("finishTime", DecimalType(4, 2), True),
    StructField("averageSpeed", DecimalType(5, 3), True)
])

# Load data
file_path = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/raceData/raceData.txt"
race_data = spark.read.option("delimiter", "|") \
    .option("header", "true") \
    .schema(schema) \
    .csv(file_path)

# Create dimension tables
race_dim = race_data.groupBy("raceID", "raceDistance", "raceCountry").agg(
    first("raceName").alias("raceName")
)
runner_dim = race_data.select("runnerID", "runnerBirthYear", "runnerGender", "runnerCountry").distinct()
date_dim = race_data.select("raceDate").distinct() \
    .withColumn("year", race_data.raceDate.substr(1, 4)) \
    .withColumn("month", race_data.raceDate.substr(6, 2)) \
    .withColumn("day", race_data.raceDate.substr(9, 2))
age_category_dim = race_data.select("ageCategoryCode", "ageCategoryTitle").distinct()

# Create fact table
fact_table = race_data.select(
    "raceID", "runnerID", "raceDate", "ageCategoryCode", "performance", "finishTime", "averageSpeed"
)

# Write dimension tables to storage (Parquet format)
race_dim.write.mode("overwrite").parquet("output/race_dim")
runner_dim.write.mode("overwrite").parquet("output/runner_dim")
date_dim.write.mode("overwrite").parquet("output/date_dim")
age_category_dim.write.mode("overwrite").parquet("output/age_category_dim")

# Write fact table to storage
fact_table.write.mode("overwrite").parquet("output/fact_table")

print("Data warehouse created successfully in star schema format!")

# Load the dimension and fact tables back from Parquet
race_dim = spark.read.parquet("output/race_dim")
runner_dim = spark.read.parquet("output/runner_dim")
date_dim = spark.read.parquet("output/date_dim")
age_category_dim = spark.read.parquet("output/age_category_dim")
fact_table = spark.read.parquet("output/fact_table")

# Save each table as a CSV file
race_dim.write.mode("overwrite").csv("output/race_dim.csv", header=True)
runner_dim.write.mode("overwrite").csv("output/runner_dim.csv", header=True)
date_dim.write.mode("overwrite").csv("output/date_dim.csv", header=True)
fact_table.write.mode("overwrite").csv("output/fact_table.csv", header=True)
age_category_dim.write.mode("overwrite").csv("output/age_category_dim.csv", header=True)

print("Dimension and fact tables saved successfully as CSV files.")

shared_dir = "/mnt/d/Users/chriz/AUEB_Msc/BigDataSystems/BigDataProj/output"

# Save each table as a CSV file to the shared directory
race_dim.write.mode("overwrite").csv(f"{shared_dir}/race_dim.csv", header=True)
runner_dim.coalesce(1).write.mode("overwrite").csv(f"{shared_dir}/runner_dim.csv", header=True)
date_dim.write.mode("overwrite").csv(f"{shared_dir}/date_dim.csv", header=True)
age_category_dim.write.mode("overwrite").csv(f"{shared_dir}/age_category_dim.csv", header=True)
fact_table.coalesce(1).write.mode("overwrite").csv(f"{shared_dir}/fact_table.csv", header=True)

print("Dimension and fact tables saved successfully as CSV shared files.")