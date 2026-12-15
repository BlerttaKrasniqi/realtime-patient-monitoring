""".C5 Real-Time Patient Monitoring - one Lakeflow Spark Declarative Pipeline.
bronze: patients (masked) + vitals (Auto Loader)  ->  silver: validated vitals + quarantine
->  gold: anomalies (streaming), vitals per minute, latest patient status.
Pipeline settings must define:  catalog, landing_path
"""
from pyspark import pipelines as dp
from pyspark.sql import functions as F
 
CAT           = spark.conf.get("catalog")        # e.g. capstone_five
LANDING       = spark.conf.get("landing_path")   # e.g. /Volumes/capstone_five/project/landing
VITALS_PATH   = f"{LANDING}/vitals/"
PATIENTS_PATH = f"{LANDING}/patients/patients/"
 
VITALS_SCHEMA = "patient_id STRING, ts STRING, heart_rate INT, glucose INT, spo2 INT"
 
# =====================================================================
# BRONZE
# =====================================================================
@dp.materialized_view(
    name=f"{CAT}.bronze.dim_patients",
    comment="Synthea patient master, deduplicated. PII columns are masked by Unity Catalog.",
    schema=(
        "patient_id STRING NOT NULL, "
        "birthdate DATE, "
        "gender STRING, "
        f"first_name STRING MASK {CAT}.project.mask_pii, "
        f"last_name STRING MASK {CAT}.project.mask_pii, "
        f"ssn STRING MASK {CAT}.project.mask_ssn, "
        f"address STRING MASK {CAT}.project.mask_pii"
    ))
@dp.expect_or_drop("has_patient_id", "patient_id IS NOT NULL")
def dim_patients():
    return (spark.read.option("header", True).csv(PATIENTS_PATH)
            .select(F.col("Id").alias("patient_id"),
                    F.to_date("BIRTHDATE").alias("birthdate"),
                    F.col("GENDER").alias("gender"),
                    F.col("FIRST").alias("first_name"),
                    F.col("LAST").alias("last_name"),
                    F.col("SSN").alias("ssn"),
                    F.col("ADDRESS").alias("address"))
            .dropDuplicates(["patient_id"]))


@dp.table(
    name=f"{CAT}.bronze.vitals",
    comment="Raw IoT vitals ingested incrementally by Auto Loader (exactly-once, checkpoints managed by the pipeline)")
def bronze_vitals():
    return (spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("rescuedDataColumn", "_rescued_data")
            .schema(VITALS_SCHEMA)
            .load(VITALS_PATH)
            .select("*",
                    F.current_timestamp().alias("_ingest_ts"),
                    F.col("_metadata.file_path").alias("_source_file")))
 
# =====================================================================
# SILVER
# =====================================================================
@dp.materialized_view(
    name=f"{CAT}.silver.dim_patients_clinical",
    comment="PII-free patient attributes - the only patient data the vitals flow ever reads")
def dim_patients_clinical():
    return (spark.read.table(f"{CAT}.bronze.dim_patients")
            .select("patient_id", "gender", "birthdate",
                    F.floor(F.months_between(F.current_date(), "birthdate") / 12)
                     .cast("int").alias("age")))
 
 
QUALITY_RULES = {
    "has_patient_id":   "patient_id IS NOT NULL",
    "valid_timestamp":  "ts IS NOT NULL",
    "valid_heart_rate": "heart_rate BETWEEN 20 AND 250",
    "valid_spo2":       "spo2 BETWEEN 50 AND 100",
    "valid_glucose":    "glucose BETWEEN 20 AND 600",
    "known_patient":    "gender IS NOT NULL",
}
 
def failed_rules_col():
    checks = [F.when(~F.coalesce(F.expr(cond), F.lit(False)), F.lit(name))
              for name, cond in QUALITY_RULES.items()]
    return F.filter(F.array(*checks), lambda x: x.isNotNull())
 
 
@dp.temporary_view(name="vitals_validated")
def vitals_validated():
    patients = spark.read.table(f"{CAT}.silver.dim_patients_clinical")
    return (spark.readStream.table(f"{CAT}.bronze.vitals")
            .withColumn("ts", F.to_timestamp("ts"))
            .withWatermark("ts", "10 minutes")                       # tolerate late device data
            .dropDuplicatesWithinWatermark(["patient_id", "ts"])      # bounded-state dedupe
            .join(F.broadcast(patients), "patient_id", "left")
            .withColumn("failed_rules", failed_rules_col()))
 
 
@dp.table(
    name=f"{CAT}.silver.vitals",
    comment="Validated, deduplicated vitals enriched with PII-free patient attributes")
@dp.expect_all_or_drop(QUALITY_RULES)
def silver_vitals():
    return spark.readStream.table("vitals_validated").drop("failed_rules", "_rescued_data")
 
 
@dp.table(
    name=f"{CAT}.silver.vitals_quarantine",
    comment="Readings rejected by data-quality rules, with the rules they failed")
def silver_vitals_quarantine():
    return (spark.readStream.table("vitals_validated")
            .where(F.size("failed_rules") > 0)
            .withColumn("quarantined_ts", F.current_timestamp()))
 
# =====================================================================
# GOLD
# =====================================================================
ANOMALY_RULES = [   # (type, anomaly condition, HIGH-severity condition)
    ("TACHYCARDIA",  "heart_rate > 100", "heart_rate >= 130"),
    ("BRADYCARDIA",  "heart_rate < 50",  "heart_rate < 40"),
    ("LOW_SPO2",     "spo2 < 90",        "spo2 < 85"),
    ("HIGH_GLUCOSE", "glucose > 180",    "glucose > 250"),
    ("LOW_GLUCOSE",  "glucose < 70",     "glucose < 54"),
]
 
@dp.table(
    name=f"{CAT}.gold.anomalies",
    comment="One row per abnormal vital sign; feeds the SQL alert")
def gold_anomalies():
    checks = F.array(*[
        F.when(F.expr(cond),
               F.struct(F.lit(name).alias("alert_type"),
                        F.when(F.expr(high), "HIGH").otherwise("MEDIUM").alias("severity")))
        for name, cond, high in ANOMALY_RULES])
    return (spark.readStream.table(f"{CAT}.silver.vitals")
            .withColumn("a", F.explode(F.filter(checks, lambda x: x.isNotNull())))
            .select("patient_id", "ts",
                    F.current_timestamp().alias("detected_ts"),
                    "heart_rate", "spo2", "glucose",
                    F.col("a.alert_type").alias("alert_type"),
                    F.col("a.severity").alias("severity"),
                    "gender", "age"))
 
 
@dp.materialized_view(
    name=f"{CAT}.gold.vitals_1min",
    comment="Per-patient vitals per minute (dashboard trends)")
def gold_vitals_1min():
    return (spark.read.table(f"{CAT}.silver.vitals")
            .groupBy(F.window("ts", "1 minute").alias("w"), "patient_id")
            .agg(F.round(F.avg("heart_rate"), 1).alias("avg_hr"),
                 F.max("heart_rate").alias("max_hr"),
                 F.round(F.avg("glucose"), 1).alias("avg_glucose"),
                 F.min("spo2").alias("min_spo2"),
                 F.count("*").alias("readings"))
            .select(F.col("w.start").alias("minute_start"), F.col("w.end").alias("minute_end"),
                    "patient_id", "avg_hr", "max_hr", "avg_glucose", "min_spo2", "readings"))
 
 
@dp.materialized_view(
    name=f"{CAT}.gold.patient_status",
    comment="Latest reading and current status per monitored patient (live monitoring board)")
def gold_patient_status():
    latest = (spark.read.table(f"{CAT}.silver.vitals")
              .groupBy("patient_id", "gender", "age")
              .agg(F.max("ts").alias("last_reading_ts"),
                   F.max_by("heart_rate", "ts").alias("heart_rate"),
                   F.max_by("glucose", "ts").alias("glucose"),
                   F.max_by("spo2", "ts").alias("spo2")))
    abnormal = ((F.col("heart_rate") > 100) | (F.col("heart_rate") < 50) | (F.col("spo2") < 90) |
                (F.col("glucose") > 180) | (F.col("glucose") < 70))
    return latest.withColumn("status", F.when(abnormal, "ALERT").otherwise("OK"))