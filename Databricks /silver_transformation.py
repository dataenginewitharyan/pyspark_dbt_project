# Databricks notebook source
# DBTITLE 1,Imports & Helper Function (load_to_silver)
from pyspark.sql import functions as F
from pyspark.sql.window import Window

spark.sql("CREATE SCHEMA IF NOT EXISTS pyspark_dbt.silver")


def load_to_silver(df, table_name, key_col, cdc_col="last_updated_timestamp"):
    silver_table = f"pyspark_dbt.silver.{table_name}"
    temp_view = f"src_{table_name}"

    # 1. Deduplicate latest row per key + add audit timestamp
    w = Window.partitionBy(key_col).orderBy(F.col(cdc_col).desc())
    df_clean = (
        df.withColumn("rn", F.row_number().over(w))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .withColumn("process_timestamp", F.current_timestamp())
    )

    # 2. Create Silver table once if it doesn't exist yet
    if not spark.catalog.tableExists(silver_table):
        (
            df_clean.write.format("delta")
            .mode("overwrite")
            .saveAsTable(silver_table)
        )

    # 3. Upsert into Silver table
    df_clean.createOrReplaceTempView(temp_view)
    spark.sql(f"""
        MERGE INTO {silver_table} AS trg
        USING {temp_view} AS src
        ON trg.{key_col} = src.{key_col}
        WHEN MATCHED AND src.{cdc_col} >= trg.{cdc_col} THEN
          UPDATE SET *
        WHEN NOT MATCHED THEN
          INSERT *
    """)

# COMMAND ----------

# DBTITLE 1,Customers
df_cust = spark.read.table("pyspark_dbt.bronze.customers")

df_cust_clean = (
    df_cust.withColumn("domain", F.split(F.col("email"), "@")[1])
    .withColumn("phone_number", F.regexp_replace(F.col("phone_number"), r"[^0-9]", ""))
    .withColumn("full_name", F.concat_ws(" ", F.trim(F.col("first_name")), F.trim(F.col("last_name"))))
    .withColumn("city", F.trim(F.col("city")))
    .withColumn("signup_date", F.to_date(F.col("signup_date")))
    .drop("first_name", "last_name")
)

load_to_silver(df_cust_clean, table_name="customers", key_col="customer_id")

# COMMAND ----------

# DBTITLE 1,Drivers
df_driver = spark.read.table("pyspark_dbt.bronze.drivers")

df_driver_clean = (
    df_driver.withColumn("phone_number", F.regexp_replace(F.col("phone_number"), r"[^0-9]", ""))
    .withColumn("full_name", F.concat_ws(" ", F.trim(F.col("first_name")), F.trim(F.col("last_name"))))
    .withColumn("city", F.trim(F.col("city")))
    .drop("first_name", "last_name")
)

load_to_silver(df_driver_clean, table_name="drivers", key_col="driver_id")

# COMMAND ----------

# DBTITLE 1,Trips
'''
df_trips = spark.read.table("pyspark_dbt.bronze.trips")

df_trips_clean = (
    df_trips.withColumn("payment_method", F.trim(F.col("payment_method")))
    .withColumn("trip_status", F.trim(F.col("trip_status")))
    .withColumn("trip_start_time", F.to_timestamp(F.col("trip_start_time")))
    .withColumn("trip_end_time", F.to_timestamp(F.col("trip_end_time")))
    .filter((F.col("distance_km") >= 0) & (F.col("fare_amount") >= 0))
)

load_to_silver(df_trips_clean, table_name="trips", key_col="trip_id")
'''


# COMMAND ----------

# DBTITLE 1,Locations
df_loc = spark.read.table("pyspark_dbt.bronze.locations")

df_loc_clean = (
    df_loc.withColumn("city", F.trim(F.col("city")))
    .withColumn("state", F.trim(F.col("state")))
    .withColumn("country", F.upper(F.trim(F.col("country"))))
)

load_to_silver(df_loc_clean, table_name="locations", key_col="location_id")

# COMMAND ----------

# DBTITLE 1,Payments
from pyspark.sql.functions import col, lower, to_timestamp, trim, when

df_pay = spark.read.table("pyspark_dbt.bronze.payments")

df_pay_trimmed = (
    df_pay
    .withColumn("payment_method", trim(col("payment_method")))
    .withColumn("payment_status", trim(col("payment_status")))
)

method_lower = lower(col("payment_method"))
status_lower = lower(col("payment_status"))

df_pay_clean = (
    df_pay_trimmed
    .withColumn("transaction_time", to_timestamp(col("transaction_time")))
    .withColumn(
        "online_payment_status",
        when((method_lower == "card") & (status_lower == "success"), "online-success")
        .when((method_lower == "card") & (status_lower == "pending"), "online-pending")
        .when((method_lower == "card") & (status_lower == "failed"), "online-failed")
        .when(method_lower == "card", "online-other")
        .otherwise("offline"),
    )
    .filter(col("amount") >= 0)
)


load_to_silver(df_pay_clean, table_name="payments", key_col="payment_id")

# COMMAND ----------

# DBTITLE 1,Vehicles
df_veh = spark.read.table("pyspark_dbt.bronze.vehicles")

df_veh_clean = (
    df_veh.withColumn("license_plate", F.upper(F.trim(F.col("license_plate"))))
    .withColumn("vehicle_type", F.trim(F.col("vehicle_type")))
    .withColumn("make",F.upper(col("make")))

)

load_to_silver(df_veh_clean, table_name="vehicles", key_col="vehicle_id")

# COMMAND ----------

# DBTITLE 1,Verify All 6 Silver Tables
# MAGIC %sql
# MAGIC SELECT 'customers' AS tbl, COUNT(*) AS cnt FROM pyspark_dbt.silver.customers
# MAGIC UNION ALL
# MAGIC SELECT 'drivers', COUNT(*) FROM pyspark_dbt.silver.drivers
# MAGIC UNION ALL
# MAGIC SELECT 'locations', COUNT(*) FROM pyspark_dbt.silver.locations
# MAGIC UNION ALL
# MAGIC SELECT 'payments', COUNT(*) FROM pyspark_dbt.silver.payments
# MAGIC UNION ALL
# MAGIC SELECT 'vehicles', COUNT(*) FROM pyspark_dbt.silver.vehicles;