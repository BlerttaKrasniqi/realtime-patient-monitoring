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

# MAGIC %sql
# MAGIC -- Least privilege, individual principals (workspace admin cannot create account groups)
# MAGIC -- Engineer (Gresa): builds and runs the pipeline
# MAGIC GRANT USE CATALOG ON CATALOG capstone_five TO `gresa.nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA capstone_five.bronze TO `gresa.nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA capstone_five.silver TO `gresa.nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT, MODIFY, CREATE TABLE, CREATE MATERIALIZED VIEW ON SCHEMA capstone_five.gold   TO `gresa.nuredini@genpact.com`;
# MAGIC GRANT USE SCHEMA, SELECT, CREATE TABLE ON SCHEMA capstone_five.project TO `gresa.nuredini@genpact.com`;
# MAGIC
# MAGIC GRANT EXECUTE ON FUNCTION capstone_five.project.mask_pii TO `gresa.nuredini@genpact.com`;
# MAGIC GRANT EXECUTE ON FUNCTION capstone_five.project.mask_ssn TO `gresa.nuredini@genpact.com`;
# MAGIC GRANT READ VOLUME, WRITE VOLUME ON VOLUME capstone_five.project.landing     TO `gresa.nuredini@genpact.com`;
# MAGIC GRANT READ VOLUME, WRITE VOLUME ON VOLUME capstone_five.project.checkpoints TO `gresa.nuredini@genpact.com`;
# MAGIC -- Analyst (Virender): gold only. Uncomment when his exact login is confirmed
# MAGIC -- GRANT USE CATALOG ON CATALOG capstone_five TO `<virender_login>`;
# MAGIC -- GRANT USE SCHEMA, SELECT ON SCHEMA capstone_five.gold TO `<virender_login>`;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER MATERIALIZED VIEW capstone_five.bronze.dim_patients          SET TAGS ('domain'='clinical','contains_pii'='true','layer'='bronze');
# MAGIC ALTER STREAMING TABLE   capstone_five.bronze.vitals                SET TAGS ('domain'='clinical','contains_phi'='true','layer'='bronze');
# MAGIC ALTER MATERIALIZED VIEW capstone_five.silver.dim_patients_clinical SET TAGS ('domain'='clinical','contains_pii'='false','layer'='silver');
# MAGIC ALTER STREAMING TABLE   capstone_five.silver.vitals                SET TAGS ('domain'='clinical','contains_phi'='true','layer'='silver');
# MAGIC ALTER STREAMING TABLE   capstone_five.silver.vitals_quarantine     SET TAGS ('domain'='clinical','contains_phi'='true','layer'='silver','purpose'='data_quality');
# MAGIC ALTER STREAMING TABLE   capstone_five.gold.anomalies               SET TAGS ('domain'='clinical','contains_phi'='true','layer'='gold');
# MAGIC ALTER MATERIALIZED VIEW capstone_five.gold.vitals_1min             SET TAGS ('domain'='clinical','layer'='gold');
# MAGIC ALTER MATERIALIZED VIEW capstone_five.gold.patient_status          SET TAGS ('domain'='clinical','layer'='gold');

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT current_user() AS me, capstone_five.project.can_see_pii() AS can_see_pii;
# MAGIC
# MAGIC SELECT patient_id, first_name, last_name, ssn, address, gender, birthdate
# MAGIC FROM capstone_five.bronze.dim_patients LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC MERGE INTO capstone_five.project.pii_access_list t
# MAGIC USING (SELECT current_user() AS user_email, 'Governance demo' AS reason) s
# MAGIC ON lower(t.user_email) = lower(s.user_email)
# MAGIC WHEN NOT MATCHED THEN INSERT (user_email, reason, added_ts) VALUES (s.user_email, s.reason, current_timestamp());

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Now in the access list -> same query shows real values
# MAGIC SELECT current_user() AS me, capstone_five.project.can_see_pii() AS can_see_pii;
# MAGIC SELECT patient_id, first_name, last_name, ssn, address FROM capstone_five.bronze.dim_patients LIMIT 5;

# COMMAND ----------

# MAGIC %sql
# MAGIC DELETE FROM capstone_five.project.pii_access_list WHERE lower(user_email) = lower(current_user());

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT DISTINCT source_table_full_name AS source, target_table_full_name AS target, entity_type
# MAGIC FROM system.access.table_lineage
# MAGIC WHERE (source_table_catalog = 'capstone_five' OR target_table_catalog = 'capstone_five')
# MAGIC   AND source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
# MAGIC ORDER BY source, target;

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW GRANTS ON SCHEMA capstone_five.gold;
# MAGIC SHOW GRANTS ON SCHEMA capstone_five.bronze;
# MAGIC
# MAGIC SELECT schema_name, table_name, tag_name, tag_value
# MAGIC FROM capstone_five.information_schema.table_tags
# MAGIC ORDER BY schema_name, table_name, tag_name;
# MAGIC
# MAGIC SELECT table_schema, table_name, column_name, mask_name
# MAGIC FROM capstone_five.information_schema.column_masks;
