import dlt
from pyspark.sql.functions import *

# ==============================================================================
# GOLD LAYER: Curated Analytics & Star Schema Dimensions
# ==============================================================================
# Production-ready aggregated metrics optimized for Power BI, Databricks SQL Warehouses, and ML.

@dlt.table(
    name="gold_daily_sales_summary",
    comment="Curated daily sales performance aggregated by customer segment",
    table_properties={
        "quality": "gold",
        "delta.autoOptimize.optimizeWrite": "true",
        "delta.autoOptimize.autoCompact": "true"
    }
)
def gold_daily_sales_summary():
    orders = dlt.read("silver_orders_cleansed")
    
    return (
        orders.groupBy(
            to_date(col("order_timestamp")).alias("sale_date"),
            col("order_status")
        )
        .agg(
            count("order_id").alias("total_orders"),
            round(sum("order_total"), 2).alias("total_revenue"),
            round(avg("order_total"), 2).alias("avg_order_value")
        )
    )
