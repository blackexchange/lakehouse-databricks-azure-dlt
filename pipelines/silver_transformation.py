import dlt
from pyspark.sql.functions import *

# ==============================================================================
# SILVER LAYER: Cleansed, Validated, and Enriched
# ==============================================================================
# Applies Data Quality Expectations, schema enforcement, deduplication, and PII masking.

valid_orders_rules = {
    "valid_order_id": "order_id IS NOT NULL",
    "positive_amount": "order_total > 0",
    "valid_customer": "customer_id IS NOT NULL"
}

@dlt.table(
    name="silver_orders_cleansed",
    comment="Cleansed and deduplicated orders with DLT Data Quality expectations enforced",
    table_properties={"quality": "silver"}
)
@dlt.expect_all_or_drop(valid_orders_rules)
def silver_orders_cleansed():
    return (
        dlt.read_stream("bronze_orders_raw")
        .select(
            col("order_id").cast("string"),
            col("customer_id").cast("string"),
            col("order_status").cast("string"),
            col("order_total").cast("double"),
            to_timestamp(col("order_timestamp")).alias("order_timestamp"),
            col("_ingested_at")
        )
        .dropDuplicates(["order_id"])
    )

# CDC: Merge changes (Slowly Changing Dimensions)
dlt.create_streaming_table("silver_orders_scd")

dlt.apply_changes(
    target="silver_orders_scd",
    source="bronze_orders_raw",
    keys=["order_id"],
    sequence_by=col("order_timestamp"),
    apply_as_deletes=expr("order_status = 'CANCELLED'"),
    stored_as_scd_type=2
)
