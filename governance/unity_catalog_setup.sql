-- =============================================================================
-- UNITY CATALOG ENTERPRISE GOVERNANCE SETUP
-- 3-Level Namespace: catalog.schema.table
-- =============================================================================

-- 1. Create Catalogs
CREATE CATALOG IF NOT EXISTS lakehouse_prod
  COMMENT 'Production Enterprise Lakehouse on Azure Databricks';

-- 2. Create Schemas / Databases
CREATE SCHEMA IF NOT EXISTS lakehouse_prod.bronze
  COMMENT 'Raw unstructured & structured streaming ingestion layer';

CREATE SCHEMA IF NOT EXISTS lakehouse_prod.silver
  COMMENT 'Enriched, deduplicated, and validated data layer';

CREATE SCHEMA IF NOT EXISTS lakehouse_prod.gold
  COMMENT 'Curated business-ready dimensional models for Power BI';

-- 3. Access Control (RBAC Policies)
-- Data Engineers Squad (Full pipeline control)
GRANT USAGE, CREATE ON CATALOG lakehouse_prod TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA lakehouse_prod.silver TO `data_engineers`;

-- Analytics & Data Scientists (Read-only on Gold & Silver)
GRANT USAGE ON CATALOG lakehouse_prod TO `analytics_readers`;
GRANT USAGE, SELECT ON SCHEMA lakehouse_prod.gold TO `analytics_readers`;

-- 4. Tagging & Data Classification (Auditing & Compliance)
ALTER TABLE lakehouse_prod.silver.silver_orders_cleansed
  SET TAGS ('tier' = 'silver', 'confidentiality' = 'internal', 'data_quality_enforced' = 'true');
