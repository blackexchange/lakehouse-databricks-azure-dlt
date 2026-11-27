-- =============================================================================
-- UNITY CATALOG ENTERPRISE GOVERNANCE SETUP
-- Domain: Goldenergy Electric Grid Ecosystem (Affinity)
-- 3-Level Namespace: goldenergy_prod.schema.table
-- =============================================================================

-- 1. Create Catalogs
CREATE CATALOG IF NOT EXISTS goldenergy_prod
  COMMENT 'Production Enterprise Lakehouse for Goldenergy Grid & Billing Systems';

-- 2. Create Medallion Schemas
CREATE SCHEMA IF NOT EXISTS goldenergy_prod.bronze
  COMMENT 'Raw IoT smart meter readings and continuous event telemetry';

CREATE SCHEMA IF NOT EXISTS goldenergy_prod.silver
  COMMENT 'Cleansed, validated electrical measurements and SCD2 consumer contracts';

CREATE SCHEMA IF NOT EXISTS goldenergy_prod.gold
  COMMENT 'Curated dimensional models for Power BI, CCEE settlement, and regulatory reporting';

-- 3. Fine-grained Access Control (RBAC Policies)
-- Data Engineering Squad (Pipeline execution and DDL)
GRANT USAGE, CREATE ON CATALOG goldenergy_prod TO `data_engineers`;
GRANT ALL PRIVILEGES ON SCHEMA goldenergy_prod.silver TO `data_engineers`;

-- Energy Trading, Billing & Analytics Squads (Read-only on Gold)
GRANT USAGE ON CATALOG goldenergy_prod TO `energy_traders_and_analysts`;
GRANT USAGE, SELECT ON SCHEMA goldenergy_prod.gold TO `energy_traders_and_analysts`;

-- 4. Regulatory Audit Tags & Compliance (ANEEL / CCEE / LGPD)
ALTER TABLE goldenergy_prod.silver.silver_meter_readings_cleansed
  SET TAGS (
    'sector' = 'energy_utilities',
    'entity' = 'smart_meter_telemetry',
    'data_quality' = 'dlt_expectations_enforced',
    'compliance' = 'regulatory_aneel_audited'
  );
