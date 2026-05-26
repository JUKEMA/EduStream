import os
import json
import time
import random
import uuid
import logging
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "academic_events")
CSV_PATH        = os.getenv("CSV_PATH", "../data/Students Performance Dataset.csv")
EPS             = float(os.getenv("EVENTS_PER_SECOND", "2"))
CURRENT_WEEK    = 14

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PRODUCER] %(levelname)s %(message)s",
)
log = logging.getLogger("producer")

PAYLOAD_FIELDS = {
    "attendance_pct":       "Attendance (%)",
    "midterm_score":        "Midterm_Score",
    "assignments_avg":      "Assignments_Avg",
    "quizzes_avg":          "Quizzes_Avg",
    "participation_score":  "Participation_Score",
    "study_hours_week":     "Study_Hours_per_Week",
    "stress_level":         "Stress_Level (1-10)",
    "sleep_hours":          "Sleep_Hours_per_Night",
    "projects_score":       "Projects_Score",
    "final_score":          "Final_Score",
}

NOISE_PARAMS = {
    "attendance_pct":      (0, 3.0),
    "midterm_score":       (0, 2.5),
    "assignments_avg":     (0, 2.0),
    "quizzes_avg":         (0, 2.0),
    "participation_score": (0, 0.5),
    "study_hours_week":    (0, 1.0),
    "stress_level":        (0, 0.5),
    "sleep_hours":         (0, 0.3),
    "projects_score":      (0, 2.0),
    "final_score":         (0, 2.0),
}

CLAMPS = {
    "attendance_pct":      (0,   100),
    "midterm_score":       (0,   100),
    "assignments_avg":     (0,   100),
    "quizzes_avg":         (0,   100),
    "participation_score": (1,    10),
    "study_hours_week":    (0,    40),
    "stress_level":        (1,    10),
    "sleep_hours":         (3,    12),
    "projects_score":      (0,   100),
    "final_score":         (0,   100),
}


def clamp(val, lo, hi):
    return max(lo, min(hi, val))


def build_event(row: pd.Series, week: int) -> dict:
    payload = {}
    for evt_field, csv_col in PAYLOAD_FIELDS.items():
        base = float(row.get(csv_col, 0))
        mu, sigma = NOISE_PARAMS[evt_field]
        noisy = base + random.gauss(mu, sigma)
        lo, hi = CLAMPS[evt_field]
        payload[evt_field] = round(clamp(noisy, lo, hi), 2)

    dept_map   = {"CS": 0, "Engineering": 1, "Mathematics": 2, "Business": 3}
    gender_map = {"Male": 0, "Female": 1}

    payload["gender_enc"]     = int(gender_map.get(str(row.get("Gender", "Male")), 0))
    payload["dept_enc"]       = int(dept_map.get(str(row.get("Department", "CS")), 0))
    payload["extracurr_enc"]  = int(1 if str(row.get("Extracurricular_Activities", "No")) == "Yes" else 0)
    payload["internet_enc"]   = int(1 if str(row.get("Internet_Access_at_Home", "Yes")) == "Yes" else 0)
    payload["parent_edu_enc"] = int({
        "High School": 0, "Bachelor": 1, "Bachelor's": 1,
        "Master": 2, "Master's": 2, "PhD": 3,
    }.get(str(row.get("Parent_Education_Level", "Bachelor")), 1))
    payload["family_inc_enc"] = int({"Low": 0, "Medium": 1, "High": 2}.get(
        str(row.get("Family_Income_Level", "Medium")), 1))
    payload["age"] = int(row.get("Age", 20))

    return {
        "event_id":   f"evt_{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}_{uuid.uuid4().hex[:6]}",
        "timestamp":  datetime.now(timezone.utc).isoformat(),
        "student_id": int(str(row.get("Student_ID", 0)).lstrip("S") or 0),
        "department": str(row.get("Department", "Unknown")),
        "gender":     str(row.get("Gender", "Unknown")),
        "event_type": "academic_update",
        "payload":    payload,
        "metadata": {
            "semester": "2026-1",
            "week":     week,
        },
    }


def get_producer(retries: int = 20, delay: float = 5.0) -> KafkaProducer:
    for attempt in range(1, retries + 1):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: str(k).encode("utf-8"),
                acks="all",
                retries=3,
                max_block_ms=10_000,
            )
            log.info(f"Conectado a Kafka en {KAFKA_BOOTSTRAP}")
            return producer
        except NoBrokersAvailable:
            log.warning(f"Kafka no disponible (intento {attempt}/{retries}). Reintentando en {delay}s...")
            time.sleep(delay)
    raise RuntimeError(f"No se pudo conectar a Kafka tras {retries} intentos.")


def load_dataset(path: str) -> pd.DataFrame:
    if os.path.exists(path):
        df = pd.read_csv(path)
        log.info(f"Dataset cargado: {len(df)} estudiantes desde {path}")
        return df
    log.warning(f"CSV no encontrado en {path}. Generando datos sintéticos...")
    return generate_synthetic_data(5000)


def generate_synthetic_data(n: int = 5000) -> pd.DataFrame:
    rng = random.Random(42)
    departments  = ["CS", "Engineering", "Mathematics", "Business"]
    genders      = ["Male", "Female"]
    edu_levels   = ["High School", "Bachelor", "Master", "PhD"]
    income_levels = ["Low", "Medium", "High"]

    rows = []
    for i in range(1, n + 1):
        att  = rng.gauss(78, 12)
        mid  = rng.gauss(65, 15)
        asg  = rng.gauss(70, 12)
        quz  = rng.gauss(68, 14)
        proj = rng.gauss(72, 13)
        fin  = rng.gauss(67, 14)
        total = att*0.15 + mid*0.20 + asg*0.15 + quz*0.10 + proj*0.20 + fin*0.20
        rows.append({
            "Student_ID":                 i,
            "Age":                        rng.randint(18, 30),
            "Gender":                     rng.choice(genders),
            "Department":                 rng.choice(departments),
            "Attendance (%)":             clamp(att,  0, 100),
            "Midterm_Score":              clamp(mid,  0, 100),
            "Final_Score":                clamp(fin,  0, 100),
            "Assignments_Avg":            clamp(asg,  0, 100),
            "Quizzes_Avg":                clamp(quz,  0, 100),
            "Participation_Score":        clamp(rng.gauss(7, 1.5), 1, 10),
            "Projects_Score":             clamp(proj, 0, 100),
            "Study_Hours_per_Week":       clamp(rng.gauss(15, 6), 0, 40),
            "Stress_Level (1-10)":        clamp(rng.gauss(5, 2),  1, 10),
            "Sleep_Hours_per_Night":      clamp(rng.gauss(7, 1.2), 3, 12),
            "Extracurricular_Activities": rng.choice(["Yes", "No"]),
            "Internet_Access_at_Home":    rng.choice(["Yes", "No"]),
            "Parent_Education_Level":     rng.choice(edu_levels),
            "Family_Income_Level":        rng.choice(income_levels),
            "Total_Score":                clamp(total, 0, 100),
        })
    return pd.DataFrame(rows)


def run():
    df       = load_dataset(CSV_PATH)
    producer = get_producer()
    interval = 1.0 / EPS
    week     = CURRENT_WEEK
    idx      = 0
    sent     = 0

    log.info(f"Iniciando producción a {EPS} eventos/seg en topic '{KAFKA_TOPIC}'")

    while True:
        row   = df.iloc[idx % len(df)]
        event = build_event(row, week)

        try:
            future = producer.send(KAFKA_TOPIC, key=event["student_id"], value=event)
            future.get(timeout=5)
            sent += 1
            if sent % 100 == 0:
                log.info(f"Enviados: {sent} | student_id={event['student_id']} | semana={week}")
        except Exception as exc:
            log.error(f"Error al enviar evento: {exc}")

        idx += 1
        if idx > 0 and idx % len(df) == 0:
            week = min(week + 1, 20)
            log.info(f"Vuelta completa del dataset — semana simulada: {week}")

        time.sleep(interval + random.uniform(-0.1, 0.1) * interval)


if __name__ == "__main__":
    run()
