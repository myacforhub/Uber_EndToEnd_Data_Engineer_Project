# Databricks notebook source
# --------------------------------------------------
# Step 1: Read Map Cities JSON File
# Load the city mapping JSON file from Azure Data Lake Storage.
# Pandas is used because the mapping file is small.
# --------------------------------------------------
import pandas as pd

df=pd.read_json(f"https://adlsac.blob.core.windows.net/raw/ingestion/map_cities.json.json?sp=r&st=2026-11-28T15:17:27Z&se=2026-12-11T23:32:27Z&spr=https&sv=2026-02-06&sr=c&sig=cDL5%2BS5zPGjsILJLWu%2FveKSZAw56aD4tcLO3Ut%2B7P5s%3D")

df_spark=spark.createDataFrame(df)
display(df_spark)

# COMMAND ----------

# SAS Blob Token: <YOUR_SAS_TOKEN>

# Here, I'm using a Pandas DataFrame instead of a Spark DataFrame because we are dealing with small mapping and configuration files. We don't need distributed processing for such a small volume of data. Pandas is lightweight and sufficient for reading, filtering, and manipulating these files, whereas using Spark would introduce unnecessary execution overhead.

# Creating the DataFrame on top of json file
# '?' added just for pass the query

# Making the code dynamic so that no need to write same code again and again for each file. We can create parameters for file name and path and pass each file to create new dataframe and by converting save as table.

# Import Pandas to read and process small JSON files
import pandas as pd

# Store all the mapping file names in a list
files = [

    {"filename": "bulk_rides"},
    {"filename": "map_cancellation_reasons"},
    {"filename": "map_cities"},
    {"filename": "map_payment_methods"},
    {"filename": "map_ride_statuses"},
    {"filename": "map_vehicle_makes"},
    {"filename": "map_vehicle_types"}

]

# Loop through each mapping file
# Store the storage account's container URL and extract the filename from the dictionary

for filename in files:

    url = f"https://adlsac.blob.core.windows.net/raw/ingestion/{filename['filename']}.json.json?sp=r&st=2026-11-28T15:17:27Z&se=2026-12-11T23:32:27Z&spr=https&sv=2026-02-06&sr=c&sig=cDL5%2BS5zPGjsILJLWu%2FveKSZAw56aD4tcLO3Ut%2B7P5s%3D"

    # Read the JSON file into a Pandas DataFrame
    df = pd.read_json(url)

    # Convert the Pandas DataFrame into a Spark DataFrame
    df_spark = spark.createDataFrame(df)

    # Save the Spark DataFrame as a Delta table
    df_spark.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable(f"uber.bronze.{filename['filename']}")

    print(f"{filename} loaded successfully")