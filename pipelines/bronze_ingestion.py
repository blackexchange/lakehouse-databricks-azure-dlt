import dlt
from pyspark.sql.functions import *
from pyspark.sql.types import *

# ==============================================================================
# BRONZE LAYER: Raw Data Ingestion with Auto Loader
# ==============================================================================
# Ingests raw JSON/Parquet telemetry and transactional files incrementally from ADLS Gen2.

@dlt.table(
    name="bronze_orders_raw",
    comment="Raw streaming orders ingested incrementally from Azure Data Lake Storage (ADLS Gen2)",
    table_properties={"quality": "bronze"}
)
def bronze_orders_raw():
    source_path = "abfss://raw@datalakehouseprod.dfs.core.windows.net/orders/"
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.schemaLocation", "abfss://checkpoints@datalakehouseprod.dfs.core.windows.net/schema/orders")
        .option("cloudFiles.inferColumnTypes", "true")
        .load(source_path)
        .withColumn("_ingested_at", current_timestamp())
        .withColumn("_source_file", input_file_name())
    )
