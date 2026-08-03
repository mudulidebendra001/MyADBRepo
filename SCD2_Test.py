# Example SCD2 implementation for a table 'customer' in schema 'sales' in catalog 'main'
from pyspark.sql.functions import current_date, lit, col

# Assume 'customer_updates_df' contains new records to be merged
# Columns: customer_id, name, address

# Load existing SCD2 table
customer_scd2_df = spark.table("main.sales.customer_scd2")

# Prepare updates with SCD2 columns
updates_df = customer_updates_df.withColumn("start_date", current_date()) \
    .withColumn("end_date", lit(None).cast("date")) \
    .withColumn("is_current", lit(True))

# Identify records to expire
expire_df = customer_scd2_df.join(customer_updates_df, "customer_id") \
    .filter(
        (col("is_current") == True) &
        (
            (customer_scd2_df.name != customer_updates_df.name) |
            (customer_scd2_df.address != customer_updates_df.address)
        )
    ) \
    .select(
        customer_scd2_df["*"]
    ) \
    .withColumn("end_date", current_date()) \
    .withColumn("is_current", lit(False))

# Union new and expired records
scd2_final_df = customer_scd2_df.filter(col("is_current") == True) \
    .join(expire_df.select("customer_id"), "customer_id", "left_anti") \
    .unionByName(expire_df) \
    .unionByName(updates_df)

# Write back to SCD2 table
scd2_final_df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable("main.sales.customer_scd2")

display(spark.table("main.sales.customer_scd2"))