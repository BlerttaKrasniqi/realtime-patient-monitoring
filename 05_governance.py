# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %sql
# MAGIC USE CATALOG capstone_five;
# MAGIC
# MAGIC DESCRIBE TABLE EXTENDED bronze.dim_patients;

# COMMAND ----------

# MAGIC %md
# MAGIC ### PII access list

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE TABLE IF NOT EXISTS capstone_five.project.pii_access_list (
# MAGIC   user_email STRING NOT NULL,
# MAGIC   reason     STRING,
# MAGIC   added_ts   TIMESTAMP
# MAGIC ) COMMENT 'Users allowed to see unmasked patient PII';
# MAGIC
# MAGIC MERGE INTO capstone_five.project.pii_access_list t
# MAGIC USING (SELECT 'Gresa.Nuredini@genpact.com' AS user_email, 'Data owner - ingestion' AS reason) s
# MAGIC ON lower(t.user_email) = lower(s.user_email)
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (user_email, reason, added_ts) VALUES (s.user_email, s.reason, current_timestamp());

# COMMAND ----------

# MAGIC %md
# MAGIC ###Mask functions

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE FUNCTION capstone_five.project.mask_pii(value STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Real value only for users in pii_access_list, otherwise REDACTED'
# MAGIC RETURN CASE
# MAGIC   WHEN EXISTS (SELECT 1 FROM capstone_five.project.pii_access_list
# MAGIC                WHERE lower(trim(user_email)) = lower(current_user())) THEN value
# MAGIC   ELSE '***REDACTED***' END;
# MAGIC
# MAGIC CREATE OR REPLACE FUNCTION capstone_five.project.mask_ssn(value STRING)
# MAGIC RETURNS STRING
# MAGIC COMMENT 'Only last 4 SSN digits unless user is in pii_access_list'
# MAGIC RETURN CASE
# MAGIC   WHEN EXISTS (SELECT 1 FROM capstone_five.project.pii_access_list
# MAGIC                WHERE lower(trim(user_email)) = lower(current_user())) THEN value
# MAGIC   ELSE concat('***-**-', right(value, 4)) END;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW silver.dim_patients_clinical
# MAGIC COMMENT 'PII-free patient attributes used by the streaming pipeline'
# MAGIC AS SELECT Id AS patient_id, GENDER, BIRTHDATE
# MAGIC    FROM bronze.dim_patients;
# MAGIC
# MAGIC SELECT * FROM silver.dim_patients_clinical LIMIT 5;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Apply the mask

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN FIRST   SET MASK project.mask_pii;
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN LAST    SET MASK project.mask_pii;
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN ADDRESS SET MASK project.mask_pii;
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN SSN     SET MASK project.mask_ssn;

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE bronze.dim_patients IS 'Synthea patient master (deduplicated). PII columns FIRST, LAST, SSN, ADDRESS are masked.';
# MAGIC COMMENT ON TABLE bronze.vitals       IS 'Raw IoT vitals ingested by Auto Loader, exactly-once via checkpoint.';
# MAGIC
# MAGIC ALTER TABLE bronze.dim_patients SET TAGS ('domain' = 'clinical', 'contains_pii' = 'true', 'layer' = 'bronze');
# MAGIC ALTER TABLE bronze.vitals       SET TAGS ('domain' = 'clinical', 'contains_phi' = 'true', 'layer' = 'bronze');
# MAGIC
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN FIRST   SET TAGS ('pii' = 'name');
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN LAST    SET TAGS ('pii' = 'name');
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN SSN     SET TAGS ('pii' = 'government_id');
# MAGIC ALTER TABLE bronze.dim_patients ALTER COLUMN ADDRESS SET TAGS ('pii' = 'address');
# MAGIC ALTER TABLE bronze.vitals       ALTER COLUMN patient_id SET TAGS ('phi' = 'patient_identifier');

# COMMAND ----------

gre

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC GRANT USE CATALOG ON CATALOG capstone_five TO `Gresa.Nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA capstone_five.bronze TO `Gresa.Nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA capstone_five.silver TO `Gresa.Nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA capstone_five.gold   TO `Gresa.Nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA ON SCHEMA capstone_five.project TO `Gresa.Nuredini@genpact.com`;
# MAGIC GRANT READ VOLUME, WRITE VOLUME ON VOLUME capstone_five.project.landing     TO `Gresa.Nuredini@genpact.com`;
# MAGIC GRANT READ VOLUME, WRITE VOLUME ON VOLUME capstone_five.project.checkpoints TO `Gresa.Nuredini@genpact.com`;
# MAGIC GRANT SELECT ON TABLE capstone_five.project.pii_access_list TO `Gresa.Nuredini@genpact.com`;
# MAGIC
# MAGIC
# MAGIC GRANT USE CATALOG ON CATALOG capstone_five TO `Virender.Negi@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT ON SCHEMA capstone_five.gold TO `Virender.Negi@genpact.com`;

# COMMAND ----------

# MAGIC %md
# MAGIC ### Masking example

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_user() AS me,
# MAGIC        EXISTS (SELECT 1 FROM project.pii_access_list
# MAGIC                WHERE lower(user_email) = lower(current_user())) AS can_see_pii;
# MAGIC
# MAGIC SELECT Id, FIRST, LAST, SSN, ADDRESS, GENDER, BIRTHDATE
# MAGIC FROM bronze.dim_patients
# MAGIC LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO project.pii_access_list t
# MAGIC USING (SELECT 'blerta.krasniqi@genpact.com' AS user_email, 'Governance demo' AS reason) s
# MAGIC ON lower(t.user_email) = lower(s.user_email)
# MAGIC WHEN NOT MATCHED THEN
# MAGIC   INSERT (user_email, reason, added_ts) VALUES (s.user_email, s.reason, current_timestamp());

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM project.pii_access_list WHERE user_email = 'blerta.krasniqi@genpact.com';

# COMMAND ----------

# DBTITLE 1,Lineage
# MAGIC %sql
# MAGIC SELECT source_table_full_name, target_table_full_name, entity_type, event_time
# MAGIC FROM system.access.table_lineage
# MAGIC WHERE source_table_catalog = 'capstone_five' OR target_table_catalog = 'capstone_five'
# MAGIC ORDER BY event_time DESC
# MAGIC LIMIT 50;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER STREAMING TABLE   capstone_five.silver.vitals     SET TAGS ('domain' = 'clinical', 'contains_phi' = 'true', 'layer' = 'silver');
# MAGIC ALTER STREAMING TABLE   capstone_five.gold.anomalies    SET TAGS ('domain' = 'clinical', 'contains_phi' = 'true', 'layer' = 'gold');
# MAGIC ALTER MATERIALIZED VIEW capstone_five.gold.vitals_1min  SET TAGS ('domain' = 'clinical', 'layer' = 'gold');

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Data lineage (table -> table)
# MAGIC SELECT DISTINCT source_table_full_name AS source, target_table_full_name AS target, entity_type
# MAGIC FROM system.access.table_lineage
# MAGIC WHERE (source_table_catalog = 'capstone_five' OR target_table_catalog = 'capstone_five')
# MAGIC   AND source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
# MAGIC ORDER BY source, target;