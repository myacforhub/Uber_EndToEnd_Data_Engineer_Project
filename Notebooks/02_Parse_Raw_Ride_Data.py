# Databricks notebook source
# MAGIC %md
# MAGIC # 02_Parse_Raw_Ride_Data

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from uber.silver.staging_rides

# COMMAND ----------

# ---------------------------------------------------------
# STEP 2: Define the JSON schema
# ---------------------------------------------------------
# We already have the historical bulk_rides data with
# a defined structure.
# We will reuse the same schema to parse incoming
# streaming ride events.
from pyspark.sql.functions import*
from pyspark.sql.types import*

bulk_rides_schema = StructType([

    StructField("ride_id", StringType(), True),
    StructField("confirmation_number", StringType(), True),
    StructField("passenger_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),

    StructField("pickup_location_id", StringType(), True),
    StructField("dropoff_location_id", StringType(), True),

    StructField("vehicle_type_id", LongType(), True),
    StructField("vehicle_make_id", LongType(), True),
    StructField("payment_method_id", LongType(), True),
    StructField("ride_status_id", LongType(), True),
    StructField("pickup_city_id", LongType(), True),
    StructField("dropoff_city_id", LongType(), True),
    StructField("cancellation_reason_id", LongType(), True),

    StructField("passenger_name", StringType(), True),
    StructField("passenger_email", StringType(), True),
    StructField("passenger_phone", StringType(), True),

    StructField("driver_name", StringType(), True),
    StructField("driver_rating", DoubleType(), True),
    StructField("driver_phone", StringType(), True),
    StructField("driver_license", StringType(), True),

    StructField("vehicle_model", StringType(), True),
    StructField("vehicle_color", StringType(), True),
    StructField("license_plate", StringType(), True),

    StructField("pickup_address", StringType(), True),
    StructField("pickup_latitude", DoubleType(), True),
    StructField("pickup_longitude", DoubleType(), True),

    StructField("dropoff_address", StringType(), True),
    StructField("dropoff_latitude", DoubleType(), True),
    StructField("dropoff_longitude", DoubleType(), True),

    StructField("distance_miles", DoubleType(), True),
    StructField("duration_minutes", LongType(), True),

    StructField("booking_timestamp", TimestampType(), True),
    StructField("pickup_timestamp", StringType(), True),
    StructField("dropoff_timestamp", StringType(), True),

    StructField("base_fare", DoubleType(), True),
    StructField("distance_fare", DoubleType(), True),
    StructField("time_fare", DoubleType(), True),
    StructField("surge_multiplier", DoubleType(), True),

    StructField("subtotal", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("total_fare", DoubleType(), True),
    StructField("rating", DoubleType(), True)

])



# COMMAND ----------


# ---------------------------------------------------------
# STEP 3: Convert the JSON string into a structured format
# ---------------------------------------------------------

# from_json() parses the JSON string in the rides column
# using the schema defined above.
# The parsed result is stored in a new column called
# parsed_rides.

df_rides_parsed = df.withColumn("parsed_rides",from_json(col("rides"), bulk_rides_schema))


# ---------------------------------------------------------
# STEP 4: Extract the required columns
# ---------------------------------------------------------

# parsed_rides is a STRUCT column.
# Using parsed_rides.* expands all fields into separate columns.
df_rides_parsed = df_rides_parsed.select("parsed_rides.*")
display(df_rides_parsed)


# COMMAND ----------

# MAGIC %md
# MAGIC All code for , from json string schema to json column shema conversion

# COMMAND ----------


# Import required PySpark functions and data types
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ---------------------------------------------------------
# STEP 1: Read raw ride data from the Bronze layer
# ---------------------------------------------------------
# Read the raw ride events from the Bronze table.
# The rides column contains JSON data in string format.

df = spark.read.table("uber.bronze.rides_raw")
display(df)


# ---------------------------------------------------------
# STEP 2: Define the JSON schema
# ---------------------------------------------------------
# We already have the historical bulk_rides data with
# a defined structure.
# We will reuse the same schema to parse incoming streaming ride events.

bulk_rides_schema = StructType([

    StructField("ride_id", StringType(), True),
    StructField("confirmation_number", StringType(), True),
    StructField("passenger_id", StringType(), True),
    StructField("driver_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),

    StructField("pickup_location_id", StringType(), True),
    StructField("dropoff_location_id", StringType(), True),

    StructField("vehicle_type_id", LongType(), True),
    StructField("vehicle_make_id", LongType(), True),
    StructField("payment_method_id", LongType(), True),
    StructField("ride_status_id", LongType(), True),
    StructField("pickup_city_id", LongType(), True),
    StructField("dropoff_city_id", LongType(), True),
    StructField("cancellation_reason_id", LongType(), True),

    StructField("passenger_name", StringType(), True),
    StructField("passenger_email", StringType(), True),
    StructField("passenger_phone", StringType(), True),

    StructField("driver_name", StringType(), True),
    StructField("driver_rating", DoubleType(), True),
    StructField("driver_phone", StringType(), True),
    StructField("driver_license", StringType(), True),

    StructField("vehicle_model", StringType(), True),
    StructField("vehicle_color", StringType(), True),
    StructField("license_plate", StringType(), True),

    StructField("pickup_address", StringType(), True),
    StructField("pickup_latitude", DoubleType(), True),
    StructField("pickup_longitude", DoubleType(), True),

    StructField("dropoff_address", StringType(), True),
    StructField("dropoff_latitude", DoubleType(), True),
    StructField("dropoff_longitude", DoubleType(), True),

    StructField("distance_miles", DoubleType(), True),
    StructField("duration_minutes", LongType(), True),

    StructField("booking_timestamp", TimestampType(), True),
    StructField("pickup_timestamp", StringType(), True),
    StructField("dropoff_timestamp", StringType(), True),

    StructField("base_fare", DoubleType(), True),
    StructField("distance_fare", DoubleType(), True),
    StructField("time_fare", DoubleType(), True),
    StructField("surge_multiplier", DoubleType(), True),

    StructField("subtotal", DoubleType(), True),
    StructField("tip_amount", DoubleType(), True),
    StructField("total_fare", DoubleType(), True),
    StructField("rating", DoubleType(), True)

])

# ---------------------------------------------------------
# STEP 3: Convert the JSON string into a structured format
# ---------------------------------------------------------

# from_json() parses the JSON string in the rides column
# using the schema defined above.
# The parsed result is stored in a new column called ,parsed_rides.

df_rides_parsed = df.withColumn("parsed_rides",from_json(col("rides"), bulk_rides_schema))

# ---------------------------------------------------------
# STEP 4: Extract the required columns
# ---------------------------------------------------------

# parsed_rides is a STRUCT column.
# Using parsed_rides.* expands all fields into separate columns.
df_rides_parsed = df_rides_parsed.select("parsed_rides.*")
display(df_rides_parsed)


# COMMAND ----------

# MAGIC %sql
# MAGIC select * from uber.silver.silver_obt
# MAGIC