# Production Lakehouse Reference Architecture: Azure Databricks & Delta Live Tables (DLT)

[![Databricks](https://img.shields.io/badge/Databricks-Lakehouse-red?logo=databricks)](https://databricks.com/)
[![Azure](https://img.shields.io/badge/Azure-ADLS%20Gen2-blue?logo=microsoftazure)](https://azure.microsoft.com/)
[![Delta Lake](https://img.shields.io/badge/Delta-Lake%203.0-00ADD8?logo=apache)](https://delta.io/)
[![Unity Catalog](https://img.shields.io/badge/Governance-Unity%20Catalog-green)](https://docs.databricks.com/data-governance/unity-catalog/index.html)
[![Data Quality](https://img.shields.io/badge/Data%20Quality-DLT%20Expectations-orange)](https://docs.databricks.com/delta-live-tables/expectations.html)

A production-grade reference implementation demonstrating an enterprise Data Lakehouse on **Azure Databricks** following the **Medallion Architecture (Bronze -> Silver -> Gold)**, powered by **Delta Live Tables (DLT)**, **Unity Catalog Governance**, and automated **Data Quality Expectations**.

---

## Architecture Overview

```
 [Raw Ingestion]               [Curated & Cleansed]              [Business Analytics]
 ADLS Gen2 (Parquet/JSON)      Deduplication, PII Masking       Dimensional Modeling (Star)
             │                             │                              │
             ▼                             ▼                              ▼
    ┌─────────────────┐           ┌─────────────────┐           ┌─────────────────┐
    │  BRONZE LAYER   │  ──────>  │  SILVER LAYER   │  ──────>  │   GOLD LAYER    │
    │  Raw / Append   │           │ Cleansed / Enr. │           │  Fact & Dims    │
    └─────────────────┘           └─────────────────┘           └─────────────────┘
             ▲                             ▲                              ▲
             └─────────────────────────────┴──────────────────────────────┘
                                           │
                     ┌──────────────────────────────────────────┐
                     │         UNITY CATALOG GOVERNANCE         │
                     │  - Fine-grained Access Control (RBAC)    │
                     │  - Automated Column-level Lineage        │
                     │  - Audit Logging & Centralized Discovery │
                     └──────────────────────────────────────────┘
```

---

## Key Features Implemented

1. **Delta Live Tables (DLT) Declarative Pipelines:**
   - **Bronze:** Scalable streaming ingestion via Auto Loader (`cloudFiles`) into raw Delta tables.
   - **Silver:** CDC & upserts (`dlt.apply_changes`), deduplication, and schema validation.
   - **Gold:** Curated dimensional aggregates modeled for Power BI and executive analytics.
2. **Built-in Data Quality (DLT Expectations):**
   - `@dlt.expect_or_drop`: Drops malformed records with invalid primary keys.
   - `@dlt.expect_or_fail`: Halts the pipeline on critical regulatory compliance or financial violations.
3. **Enterprise Governance with Unity Catalog:**
   - Three-level namespace: `catalog.schema.table` (`lakehouse_prod.curated.fact_sales`).
   - Automated lineage tracking and RBAC permissions (`GRANT SELECT`, `GRANT USAGE`).
4. **DataOps, CI/CD & Workflows:**
   - Multi-task job definitions using **Databricks Workflows** with automated failure alerts.
   - Modular Python code organized for Git Folders / Repos.

---

## Repository Structure

```
├── pipelines/
│   ├── bronze_ingestion.py      # DLT Auto Loader ingestion
│   ├── silver_transformation.py # Cleansing, validations & CDC
│   └── gold_aggregations.py     # Business metrics & star schema
├── governance/
│   └── unity_catalog_setup.sql  # Catalogs, schemas, and RBAC policies
├── quality/
│   └── expectations_rules.json  # Data quality rules dictionary
├── workflows/
│   └── multi_task_workflow.json # Databricks Workflow orchestrator definition
└── README.md
```

---

## Quickstart & Deployment

1. **Clone to Databricks Workspace:**
   ```bash
   # Add this repository into Databricks Repos / Git Folders
   https://github.com/blackexchange/lakehouse-databricks-azure-dlt
   ```

2. **Create a Delta Live Tables Pipeline:**
   - In Databricks Workspace, navigate to **Delta Live Tables** -> **Create Pipeline**.
   - Target catalog: `lakehouse_prod`, Target schema: `silver`.
   - Source code: select `pipelines/silver_transformation.py` and `pipelines/gold_aggregations.py`.

3. **Run Governance Setup:**
   - Execute `governance/unity_catalog_setup.sql` in a Databricks SQL Warehouse to apply security roles and column tags.
