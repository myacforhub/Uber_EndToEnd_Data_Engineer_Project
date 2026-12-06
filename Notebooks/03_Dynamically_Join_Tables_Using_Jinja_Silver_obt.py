# Databricks notebook source
# MAGIC %md
# MAGIC # 03_Dynamically_Join_Tables_Using_Jinja Silver_OBT

# COMMAND ----------

# MAGIC %md
# MAGIC ## Jinja Template For OBT

# COMMAND ----------

pip install jinja2

# COMMAND ----------

# Instead of hardcoding table names, columns and conditions,
# we dynamically generate them from jinja_config.

jinja_config = [
    {
        "table": "uber.bronze.staging_rides staging_rides",
        "select": "staging_rides.ride_id, staging_rides.confirmation_number, staging_rides.passenger_id, staging_rides.driver_id, staging_rides.vehicle_id, staging_rides.pickup_location_id, staging_rides.dropoff_location_id, staging_rides.vehicle_type_id, staging_rides.vehicle_make_id, staging_rides.payment_method_id, staging_rides.ride_status_id, staging_rides.pickup_city_id, staging_rides.dropoff_city_id, staging_rides.cancellation_reason_id, staging_rides.passenger_name, staging_rides.passenger_email, staging_rides.passenger_phone, staging_rides.driver_name, staging_rides.driver_rating, staging_rides.driver_phone, staging_rides.driver_license, staging_rides.vehicle_model, staging_rides.vehicle_color, staging_rides.license_plate, staging_rides.pickup_address, staging_rides.pickup_latitude, staging_rides.pickup_longitude, staging_rides.dropoff_address, staging_rides.dropoff_latitude, staging_rides.dropoff_longitude, staging_rides.distance_miles, staging_rides.duration_minutes, staging_rides.booking_timestamp, staging_rides.pickup_timestamp, staging_rides.dropoff_timestamp, staging_rides.base_fare, staging_rides.distance_fare, staging_rides.time_fare, staging_rides.surge_multiplier, staging_rides.subtotal, staging_rides.tip_amount, staging_rides.total_fare, staging_rides.rating",
        "where": ""
    },
    {
        "table": "uber.bronze.map_vehicle_makes map_vehicle_makes",
        "select": "map_vehicle_makes.vehicle_make",
        "where": "",
        "on": "staging_rides.vehicle_make_id = map_vehicle_makes.vehicle_make_id"
    },
    {
        "table": "uber.bronze.map_vehicle_types map_vehicle_types",
        "select": "map_vehicle_types.vehicle_type, map_vehicle_types.description, map_vehicle_types.base_rate, map_vehicle_types.per_mile, map_vehicle_types.per_minute",
        "where": "",
        "on": "staging_rides.vehicle_type_id = map_vehicle_types.vehicle_type_id"
    },
    {
        "table": "uber.bronze.map_ride_statuses map_ride_statuses",
        "select": "map_ride_statuses.ride_status",
        "where": "",
        "on": "staging_rides.ride_status_id = map_ride_statuses.ride_status_id"
    },
    {
        "table": "uber.bronze.map_payment_methods map_payment_methods",
        "select": "map_payment_methods.payment_method, map_payment_methods.is_card, map_payment_methods.requires_auth",
        "where": "",
        "on": "staging_rides.payment_method_id = map_payment_methods.payment_method_id"
    },
    {
        "table": "uber.bronze.map_cities map_cities",
        "select": "map_cities.city_id as city_id,map_cities.city as pickup_city, map_cities.state, map_cities.region, map_cities.updated_at",
        "where": "",
        "on": "staging_rides.pickup_city_id = map_cities.city_id"
    },
    {
        "table": "uber.bronze.map_cancellation_reasons map_cancellation_reasons",
        "select": "map_cancellation_reasons.cancellation_reason",
        "where": "",
        "on": "staging_rides.cancellation_reason_id = map_cancellation_reasons.cancellation_reason_id"
    }
]

# COMMAND ----------

from jinja2 import Template

jinja_str = """

    SELECT 
        {% for config in jinja_config %}
            {{ config.select }} 
                {% if not loop.last %}
                    ,
                {% endif %}
        {% endfor %}
    FROM 
        {% for config in jinja_config %}
            {% if loop.first %}
                {{ config.table }}
            {% else %}
                LEFT JOIN {{ config.table }} ON {{ config.on }}
            {% endif %}
        {% endfor %}
   
        {% for  config in jinja_config %}

            {% if loop.first %}
               {% if config.where != "" %} 
                WHERE
                {% endif %}
            {% endif %}

            {{ config.where }}
                {% if not loop.last %}
                  {% if config.where != "" %}
                    AND
                  {% endif %}  
                {% endif %}
        {% endfor %}
"""


template = Template(jinja_str)
rendered_template = template.render(jinja_config=jinja_config)
print(rendered_template)

# COMMAND ----------

# Step 3: Convert the Jinja string into a template object for dynamic SQL generation.
template = Template(jinja_str)

# Step 4: Pass jinja_config to the template, replace variables and generate the final SQL query.
rendered_template = template.render(jinja_config=jinja_config)

# Step 5: Execute the generated SQL query using Spark and display the result.
display(spark.sql(rendered_template))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Meaning of each line of code in jinja2

# COMMAND ----------


# Step 1: Import Template from Jinja2
# Template helps us generate SQL queries dynamically using Python configuration.

from jinja2 import Template


# Step 2: Create a Jinja template
# We define the SQL structure using Jinja syntax.
# Instead of hardcoding table names, columns and conditions,
# we dynamically generate them from jinja_config.

jinja_str = """

SELECT

    # Iterate through each dictionary in jinja_config
    # config.select contains the columns we want to retrieve.
    # loop.last checks whether this is the last dictionary.
    # If it is not the last dictionary, add a comma between columns.

    {% for config in jinja_config %}
        {{ config.select }}
        {% if not loop.last %}, {% endif %}
    {% endfor %}


FROM

    # Iterate through all configured tables.
    # The first table becomes the main table in the FROM clause.
    # All remaining tables are connected using LEFT JOIN.
    # config.on contains the joining condition.

    {% for config in jinja_config %}

        {% if loop.first %}
            {{ config.table }}

        {% else %}
            LEFT JOIN {{ config.table }}
            ON {{ config.on }}

        {% endif %}

    {% endfor %}


    # Initialize an empty list to collect WHERE conditions.
    # Initially, the list contains no conditions.

    {% set conditions = [] %}


    # Iterate through every configuration.
    # Check whether a WHERE condition exists.
    # If it exists, append it to the conditions list.

    {% for config in jinja_config %}
        {% if config.where %}
            {% set _ = conditions.append(config.where) %}
        {% endif %}
    {% endfor %}


    # Check whether the conditions list contains any values.
    # If conditions exist, generate the WHERE clause.
    # The join() function connects multiple conditions using AND.
    # This avoids generating unnecessary WHERE or AND keywords.

    {% if conditions %}
        WHERE {{ conditions | join(' AND ') }}
    {% endif %}

"""


# Step 3: Convert the Jinja string into a template object.
# Template() prepares the SQL template for dynamic rendering.

template = Template(jinja_str)


# Step 4: Pass Python configuration to the Jinja template.
# render() replaces Jinja variables and executes loops and conditions.
# It generates the final SQL query as a string.

rendered_template = template.render(
    jinja_config=jinja_config
)


# Step 5: Execute the dynamically generated SQL query in Spark.
# spark.sql() executes the generated SQL query.
# display() shows the resulting DataFrame in the Databricks notebook.

display(spark.sql(rendered_template))

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from uber.silver.silver_obt
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC %sql
# MAGIC -- Create View for Gold layer to perform CDC (Change Data Capture) 
# MAGIC --This View will source at Gold Layer and Target table as New DimTable
# MAGIC
# MAGIC CREATE OR REPLACE VIEW uber.gold.dim_passenger AS
# MAGIC
# MAGIC SELECT
# MAGIC     passenger_id,
# MAGIC     passenger_name,
# MAGIC     passenger_email,
# MAGIC     passenger_phone
# MAGIC FROM uber.silver.silver_obt;
# MAGIC