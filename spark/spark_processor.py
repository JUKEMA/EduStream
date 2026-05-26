import os
import json
import logging
from datetime import datetime, timezone

import joblib
import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType,
    FloatType, DoubleType, TimestampType,
)
import pymongo

logging.basicConfig(level=logging.INFO, format="%(asctime)s [SPARK] %(message)s")
log = logging.getLogger("spark_processor")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_IN        = "academic_events"
TOPIC_ALERTS    = "academic_alerts"
MONGO_URI       = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB        = os.getenv("MONGO_DB", "edustream")
CHECKPOINT_DIR  = os.getenv("CHECKPOINT_DIR", "/tmp/checkpoints")
MODEL_PATH      = os.getenv("MODEL_PATH", "/app/data/model_rf.pkl")
FEATS_PATH      = os.getenv("FEATS_PATH", "/app/data/feature_cols.json")
RISK_THRESHOLD  = float(os.getenv("RISK_THRESHOLD", "0.75"))

PAYLOAD_SCHEMA = StructType([
    StructField("attendance_pct",       DoubleType(),  True),
    StructField("midterm_score",        DoubleType(),  True),
    StructField("assignments_avg",      DoubleType(),  True),
    StructField("quizzes_avg",          DoubleType(),  True),
    StructField("participation_score",  DoubleType(),  True),
    StructField("study_hours_week",     DoubleType(),  True),
    StructField("stress_level",         DoubleType(),  True),
    StructField("sleep_hours",          DoubleType(),  True),
    StructField("projects_score",       DoubleType(),  True),
    StructField("final_score",          DoubleType(),  True),
    StructField("gender_enc",           IntegerType(), True),
    StructField("dept_enc",             IntegerType(), True),
    StructField("extracurr_enc",        IntegerType(), True),
    StructField("internet_enc",         IntegerType(), True),
    StructField("parent_edu_enc",       IntegerType(), True),
    StructField("family_inc_enc",       IntegerType(), True),
    StructField("age",                  IntegerType(), True),
])

META_SCHEMA = StructType([
    StructField("semester", StringType(),  True),
    StructField("week",     IntegerType(), True),
])

EVENT_SCHEMA = StructType([
    StructField("event_id",   StringType(),  True),
    StructField("timestamp",  StringType(),  True),
    StructField("student_id", IntegerType(), True),
    StructField("department", StringType(),  True),
    StructField("gender",     StringType(),  True),
    StructField("event_type", StringType(),  True),
    StructField("payload",    PAYLOAD_SCHEMA, True),
    StructField("metadata",   META_SCHEMA,    True),
])

RIESGO_LABELS = {0: "Riesgo Alto", 1: "Riesgo Medio", 2: "Riesgo Bajo"}

_MODEL    = None
_FEATURES = None

PAYLOAD_TO_FEAT = {
    "Attendance (%)":         "attendance_pct",
    "Midterm_Score":          "midterm_score",
    "Final_Score":            "final_score",
    "Assignments_Avg":        "assignments_avg",
    "Quizzes_Avg":            "quizzes_avg",
    "Participation_Score":    "participation_score",
    "Projects_Score":         "projects_score",
    "Study_Hours_per_Week":   "study_hours_week",
    "Stress_Level (1-10)":    "stress_level",
    "Sleep_Hours_per_Night":  "sleep_hours",
    "Age":                    "age",
    "Gender_enc":             "gender_enc",
    "Dept_enc":               "dept_enc",
    "Extracurr_enc":          "extracurr_enc",
    "Internet_enc":           "internet_enc",
    "ParentEdu_enc":          "parent_edu_enc",
    "FamilyInc_enc":          "family_inc_enc",
}


def load_model():
    global _MODEL, _FEATURES
    if _MODEL is None:
        _MODEL = joblib.load(MODEL_PATH)
        with open(FEATS_PATH) as f:
            _FEATURES = json.load(f)
        log.info(f"Modelo cargado desde {MODEL_PATH}")


def predict_batch(payloads: list) -> list:
    load_model()
    rows = []
    for p in payloads:
        row = [float(p.get(PAYLOAD_TO_FEAT.get(feat, ""), 0) or 0) for feat in _FEATURES]
        rows.append(row)
    X      = np.array(rows)
    preds  = _MODEL.predict(X).tolist()
    probas = _MODEL.predict_proba(X).tolist()
    return [
        (int(preds[i]), float(probas[i][0]), float(probas[i][1]), float(probas[i][2]))
        for i in range(len(preds))
    ]


def write_to_mongo(df, epoch_id):
    load_model()
    rows = df.collect()
    if not rows:
        return

    client = pymongo.MongoClient(MONGO_URI)
    db     = client[MONGO_DB]

    events_docs  = []
    scores_ops   = []
    alerts_docs  = []
    dept_buckets = {}
    ts_batch     = datetime.now(timezone.utc).isoformat()

    payloads = []
    for row in rows:
        p = row.payload
        payloads.append({
            "attendance_pct":      getattr(p, "attendance_pct",      0) or 0,
            "midterm_score":       getattr(p, "midterm_score",        0) or 0,
            "final_score":         getattr(p, "final_score",          0) or 0,
            "assignments_avg":     getattr(p, "assignments_avg",      0) or 0,
            "quizzes_avg":         getattr(p, "quizzes_avg",          0) or 0,
            "participation_score": getattr(p, "participation_score",  0) or 0,
            "projects_score":      getattr(p, "projects_score",       0) or 0,
            "study_hours_week":    getattr(p, "study_hours_week",     0) or 0,
            "stress_level":        getattr(p, "stress_level",         0) or 0,
            "sleep_hours":         getattr(p, "sleep_hours",          0) or 0,
            "age":                 getattr(p, "age",                  0) or 0,
            "gender_enc":          getattr(p, "gender_enc",           0) or 0,
            "dept_enc":            getattr(p, "dept_enc",             0) or 0,
            "extracurr_enc":       getattr(p, "extracurr_enc",        0) or 0,
            "internet_enc":        getattr(p, "internet_enc",         0) or 0,
            "parent_edu_enc":      getattr(p, "parent_edu_enc",       0) or 0,
            "family_inc_enc":      getattr(p, "family_inc_enc",       0) or 0,
        })

    predictions = predict_batch(payloads)

    for i, row in enumerate(rows):
        pred, p_alto, p_medio, p_bajo = predictions[i]
        risk_label = RIESGO_LABELS[pred]
        dept       = row.department or "Unknown"

        event_doc = {
            "event_id":   row.event_id,
            "timestamp":  row.timestamp,
            "batch_ts":   ts_batch,
            "student_id": row.student_id,
            "department": dept,
            "gender":     row.gender,
            "risk_pred":  pred,
            "risk_label": risk_label,
            "p_alto":     round(p_alto  * 100, 2),
            "p_medio":    round(p_medio * 100, 2),
            "p_bajo":     round(p_bajo  * 100, 2),
            "payload":    payloads[i],
            "week":       getattr(row.metadata, "week", 0) if row.metadata else 0,
        }
        events_docs.append(event_doc)

        scores_ops.append(pymongo.UpdateOne(
            {"student_id": row.student_id},
            {"$set": {
                "student_id":   row.student_id,
                "department":   dept,
                "risk_pred":    pred,
                "risk_label":   risk_label,
                "p_alto":       round(p_alto  * 100, 2),
                "p_medio":      round(p_medio * 100, 2),
                "p_bajo":       round(p_bajo  * 100, 2),
                "last_updated": ts_batch,
            }},
            upsert=True,
        ))

        if p_alto >= RISK_THRESHOLD:
            alerts_docs.append({
                "student_id":   row.student_id,
                "department":   dept,
                "risk_label":   risk_label,
                "risk_prob":    round(p_alto * 100, 2),
                "detected_at":  ts_batch,
                "event_id":     row.event_id,
                "payload_snap": payloads[i],
            })

        if dept not in dept_buckets:
            dept_buckets[dept] = {"count": 0, "alto": 0, "medio": 0, "bajo": 0, "p_alto_sum": 0.0}
        dept_buckets[dept]["count"]      += 1
        dept_buckets[dept]["p_alto_sum"] += p_alto
        if pred == 0:   dept_buckets[dept]["alto"]  += 1
        elif pred == 1: dept_buckets[dept]["medio"] += 1
        else:           dept_buckets[dept]["bajo"]  += 1

    if events_docs:
        db.events.insert_many(events_docs, ordered=False)
    if scores_ops:
        db.risk_scores.bulk_write(scores_ops, ordered=False)
    if alerts_docs:
        db.alerts.insert_many(alerts_docs, ordered=False)
        log.warning(f"[Batch {epoch_id}] {len(alerts_docs)} alertas generadas")

    agg_docs = []
    for dept, stats in dept_buckets.items():
        n = stats["count"]
        agg_docs.append({
            "window_start": ts_batch,
            "department":   dept,
            "n_events":     n,
            "n_alto":       stats["alto"],
            "n_medio":      stats["medio"],
            "n_bajo":       stats["bajo"],
            "pct_alto":     round(stats["alto"] / n * 100, 2) if n else 0,
            "avg_p_alto":   round(stats["p_alto_sum"] / n * 100, 2) if n else 0,
        })
    if agg_docs:
        db.metrics_agg.insert_many(agg_docs, ordered=False)

    client.close()
    log.info(
        f"[Batch {epoch_id}] {len(rows)} eventos procesados | "
        f"{len(alerts_docs)} alertas | depts: {list(dept_buckets.keys())}"
    )


def run():
    spark = (
        SparkSession.builder
        .appName("EduStream-RiskProcessor")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.sql.streaming.checkpointLocation", CHECKPOINT_DIR)
        .config("spark.executor.memory", "1g")
        .config("spark.driver.memory",   "1g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    log.info("SparkSession iniciada")

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_IN)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", 500)
        .load()
    )

    parsed_df = (
        raw_df
        .select(from_json(col("value").cast("string"), EVENT_SCHEMA).alias("data"))
        .select("data.*")
        .filter(col("event_type") == "academic_update")
    )

    query = (
        parsed_df.writeStream
        .foreachBatch(write_to_mongo)
        .trigger(processingTime="10 seconds")
        .option("checkpointLocation", os.path.join(CHECKPOINT_DIR, "main"))
        .start()
    )

    log.info("Stream iniciado. Procesando cada 10 segundos...")
    query.awaitTermination()


if __name__ == "__main__":
    run()
