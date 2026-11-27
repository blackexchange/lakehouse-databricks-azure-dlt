import dlt
from pyspark.sql.functions import *

# ==============================================================================
# SILVER LAYER: Data Quality Enforcement & Consumer Change Capture (CDC)
# Domain: Goldenergy Electric Grid / Affinity
# ==============================================================================

# Data Quality Expectations: Discard corrupted meter readings and physical anomalies
meter_quality_rules = {
    "valid_meter_id": "meter_id IS NOT NULL",
    "valid_voltage_range": "voltage_v BETWEEN 90.0 AND 260.0",
    "valid_non_negative_power": "active_power_kw >= 0.0",
    "valid_timestamp": "reading_time IS NOT NULL"
}

@dlt.table(
    name="silver_meter_readings_cleansed",
    comment="Cleansed and deduplicated smart meter readings with strict electrical quality checks",
    table_properties={"quality": "silver"}
)
@dlt.expect_all_or_drop(meter_quality_rules)
def silver_meter_readings_cleansed():
    return (
        dlt.read_stream("bronze_meter_telemetry_raw")
        .select(
            col("meter_id").cast("string"),
            col("consumer_unit_id").cast("string"),
            col("substation_id").cast("string"),
            col("voltage_v").cast("double"),
            col("current_a").cast("double"),
            col("active_power_kw").cast("double"),
            col("reactive_power_kvar").cast("double"),
            to_timestamp(col("reading_time")).alias("reading_time"),
            col("_ingested_at")
        )
        .dropDuplicates(["meter_id", "reading_time"])
    )

# CDC: Track changes in Consumer Units & Tariff plans (SCD Type 2)
dlt.create_streaming_table("silver_consumer_unit_scd")

dlt.apply_changes(
    target="silver_consumer_unit_scd",
    source="bronze_meter_telemetry_raw",
    keys=["consumer_unit_id"],
    sequence_by=col("reading_time"),
    apply_as_deletes=expr("status = 'DECOMMISSIONED'"),
    stored_as_scd_type=2
)
