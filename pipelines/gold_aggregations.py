import dlt
from pyspark.sql.functions import *

# ==============================================================================
# GOLD LAYER: Hourly Consumption, Grid Loss Detection & Dynamic Billing
# Domain: Goldenergy Electric Grid / Affinity
# ==============================================================================

@dlt.table(
    name="gold_hourly_energy_billing",
    comment="Hourly aggregated energy consumption modeled for billing reconciliation and Power BI",
    table_properties={
        "quality": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def gold_hourly_energy_billing():
    readings = dlt.read("silver_meter_readings_cleansed")
    
    return (
        readings.groupBy(
            window(col("reading_time"), "1 hour").alias("hour_window"),
            col("consumer_unit_id"),
            col("substation_id")
        )
        .agg(
            round(sum("active_power_kw") / 60.0, 3).alias("total_consumption_kwh"),
            round(avg("voltage_v"), 2).alias("avg_voltage_v"),
            round(max("active_power_kw"), 2).alias("peak_demand_kw"),
            count("meter_id").alias("telemetry_samples_count")
        )
    )
