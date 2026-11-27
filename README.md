# Smart Grid & Energy Telemetry Lakehouse: Azure Databricks, DLT & Unity Catalog

[![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-red?logo=databricks)](https://databricks.com/)
[![Azure](https://img.shields.io/badge/Azure-Event%20Hubs%20%26%20ADLS%20Gen2-blue?logo=microsoftazure)](https://azure.microsoft.com/)
[![Delta Lake](https://img.shields.io/badge/Delta-Lake%203.0-00ADD8?logo=apache)](https://delta.io/)
[![Unity Catalog](https://img.shields.io/badge/Governance-Unity%20Catalog-green)](https://docs.databricks.com/data-governance/unity-catalog/index.html)
[![Data Quality](https://img.shields.io/badge/Data%20Quality-DLT%20Expectations-orange)](https://docs.databricks.com/delta-live-tables/expectations.html)

A production-grade reference architecture tailored for the **Energy & Utilities Sector (Goldenergy ecosystem / Affinity)**, demonstrating an end-to-end Lakehouse on **Azure Databricks** processing IoT smart meter telemetry, dynamic billing reconciliation, and regulatory compliance.

---

## Business & Domain Context

Electric utilities manage massive daily telemetry streams alongside complex billing rules:
- **Smart Meter Telemetry (IoT):** Real-time active/reactive power measurements (kW, kWh, voltage, current).
- **Tariff Reconciliation & Dynamic Pricing:** Matching hourly consumption with regulatory energy spot prices and bilateral supply contracts.
- **Data Quality Challenges:** Faulty meters transmitting negative values, voltage spikes, and duplicate packets over cellular networks.

---

## Architectural Flow (Medallion Pattern)

```
[Smart Meters / IoT Subgrid]
             │
             ▼ Streaming Ingestion (Azure Event Hubs / Kafka)
    ┌────────────────────────────────────────────────────────┐
    │ 🟤 BRONZE LAYER (Raw Telemetry Append)                 │
    │ - Tabela: bronze_meter_telemetry_raw                   │
    │ - Ingestão: Auto Loader (cloudFiles) over ADLS Gen2    │
    │ - Preserves raw telemetry JSON + arrival metadata      │
    └────────────────────────────────────────────────────────┘
             │
             ▼ Delta Live Tables (DLT) Streaming + Quality Expectations
    ┌────────────────────────────────────────────────────────┐
    │ ⚪ SILVER LAYER (Validated & Enriched Telemetry)       │
    │ - Tabela: silver_meter_readings_cleansed               │
    │ - Quality Expectations (@dlt.expect_all_or_drop):     │
    │     * meter_id IS NOT NULL                             │
    │     * voltage_v BETWEEN 90 AND 260                     │
    │     * active_power_kwh >= 0                            │
    │ - CDC via dlt.apply_changes (SCD Type 2):              │
    │     * Tracks customer contract changes and tariffs     │
    └────────────────────────────────────────────────────────┘
             │
             ▼ Business Modeling (Star Schema & Billing Aggregations)
    ┌────────────────────────────────────────────────────────┐
    │ 🟡 GOLD LAYER (Billing & Grid Analytics)               │
    │ - Star Schema Dimensional Model:                       │
    │     * fact_hourly_energy_consumption                   │
    │     * dim_consumer_unit / dim_substation               │
    │ - Use cases: Power BI dashboards, CCEE settlement,     │
    │   loss detection ML models, and customer billing       │
    └────────────────────────────────────────────────────────┘
             ▲
             │
 ┌──────────────────────────────────────────────────────────┐
 │ 🛡️ UNITY CATALOG ENTERPRISE GOVERNANCE                   │
 │ - Namespace: goldenergy_prod.silver / goldenergy_prod.gold│
 │ - Automated column-level lineage (Substation -> Billing) │
 │ - Column masking for sensitive PII (Consumer Tax ID)     │
 │ - Fine-grained Role-Based Access Control (RBAC)          │
 └──────────────────────────────────────────────────────────┘
```

---

## Repository Structure

```
├── pipelines/
│   ├── bronze_smart_meter_ingestion.py # DLT Auto Loader streaming from ADLS
│   ├── silver_meter_cleansing.py       # DLT Quality expectations & CDC (SCD 2)
│   └── gold_energy_billing.py          # Hourly aggregations & Star Schema
├── governance/
│   └── unity_catalog_energy_setup.sql  # 3-level namespace, RBAC & PII masking
├── workflows/
│   └── energy_lakehouse_workflow.json  # Multi-task Databricks Workflow
└── README.md
```

---

## Quickstart

1. **Import into Databricks Repos / Git Folders:**
   ```bash
   https://github.com/blackexchange/lakehouse-databricks-azure-dlt
   ```
2. **Execute Unity Catalog Setup:**
   Run `governance/unity_catalog_energy_setup.sql` in a Databricks SQL Warehouse.
3. **Deploy the Delta Live Tables Pipeline:**
   Target catalog: `goldenergy_prod`, Target schema: `silver`. Source files: `pipelines/`.
