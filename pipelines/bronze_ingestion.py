import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ==============================================================================
# BRONZE LAYER: IoT Smart Meter Telemetry Ingestion (Auto Loader)
# Domain: Goldenergy Electric Grid / Affinity
# ==============================================================================
# Ingests high-frequency smart meter JSON telemetry arriving from Azure Event Hubs / ADLS Gen2.

@dlt.table(
    name="bronze_meter_telemetry_raw",
    comment="Raw streaming telemetry from smart meters ingested incrementally via Auto Loader",
    table_properties={"quality": "bronze"}
)
def bronze_meter_telemetry_raw():
    source_path = "abfss://telemetry-raw@goldenergyadls.dfs.core.windows.net/smart-meters/"
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "abfss://checkpoints@goldenergyadls.dfs.core.windows.net/schema/meters")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(source_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
    )
