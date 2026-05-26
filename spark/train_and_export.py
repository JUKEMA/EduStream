"""
Entrena el modelo Random Forest sobre el dataset histórico y exporta
los artefactos necesarios para el pipeline de streaming.

Uso:
    python train_and_export.py [--csv PATH] [--out DIR]

Genera en el directorio de salida:
    model_rf.pkl        RandomForestClassifier serializado con joblib
    scaler.pkl          StandardScaler (referencia; el RF no lo requiere)
    feature_cols.json   Lista ordenada de features usadas en entrenamiento
"""
import os
import sys
import json
import argparse
import logging
import random

import numpy as np
import pandas as pd
import joblib
from sklearn.ensemble import RandomForestClassifier
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import classification_report, accuracy_score

logging.basicConfig(level=logging.INFO, format="%(asctime)s [TRAIN] %(message)s")
log = logging.getLogger("train")

FEATURE_COLS = [
    "Attendance (%)", "Midterm_Score", "Final_Score",
    "Assignments_Avg", "Quizzes_Avg", "Participation_Score",
    "Projects_Score", "Study_Hours_per_Week",
    "Stress_Level (1-10)", "Sleep_Hours_per_Night", "Age",
    "Gender_enc", "Dept_enc", "Extracurr_enc",
    "Internet_enc", "ParentEdu_enc", "FamilyInc_enc",
]

ENC_MAPS = {
    "Gender":                     {"Male": 0, "Female": 1},
    "Department":                 {"CS": 0, "Engineering": 1, "Mathematics": 2, "Business": 3},
    "Extracurricular_Activities": {"No": 0, "Yes": 1},
    "Internet_Access_at_Home":    {"No": 0, "Yes": 1},
    "Parent_Education_Level":     {
        "High School": 0, "Bachelor": 1, "Bachelor's": 1,
        "Master": 2, "Master's": 2, "PhD": 3,
    },
    "Family_Income_Level": {"Low": 0, "Medium": 1, "High": 2},
}

COL_ENC_NAMES = {
    "Gender":                     "Gender_enc",
    "Department":                 "Dept_enc",
    "Extracurricular_Activities": "Extracurr_enc",
    "Internet_Access_at_Home":    "Internet_enc",
    "Parent_Education_Level":     "ParentEdu_enc",
    "Family_Income_Level":        "FamilyInc_enc",
}


def prepare(df_raw: pd.DataFrame):
    df = df_raw.copy()

    if "Student_ID" in df.columns and df["Student_ID"].dtype == object:
        df["Student_ID"] = df["Student_ID"].str.replace(r"[^0-9]", "", regex=True).astype(int)

    def cat_riesgo(s):
        if s > 80:    return 2
        elif s >= 60: return 1
        else:         return 0

    df["Riesgo_Academico"] = df["Total_Score"].apply(cat_riesgo)

    for col, enc_col in COL_ENC_NAMES.items():
        df[enc_col] = df[col].map(ENC_MAPS[col]).fillna(0).astype(int)

    for col in FEATURE_COLS:
        if col in df.columns and df[col].isnull().any():
            df[col] = df[col].fillna(df[col].median())

    X = df[FEATURE_COLS].values
    y = df["Riesgo_Academico"].values
    return X, y


def generate_synthetic(n: int = 5000) -> pd.DataFrame:
    rng = random.Random(42)
    np.random.seed(42)
    departments = ["CS", "Engineering", "Mathematics", "Business"]
    rows = []
    for i in range(1, n + 1):
        att  = float(np.clip(np.random.normal(78, 12), 0, 100))
        mid  = float(np.clip(np.random.normal(65, 15), 0, 100))
        asg  = float(np.clip(np.random.normal(70, 12), 0, 100))
        quz  = float(np.clip(np.random.normal(68, 14), 0, 100))
        proj = float(np.clip(np.random.normal(72, 13), 0, 100))
        fin  = float(np.clip(np.random.normal(67, 14), 0, 100))
        total = att*0.15 + mid*0.20 + asg*0.15 + quz*0.10 + proj*0.20 + fin*0.20
        rows.append({
            "Student_ID":                 i,
            "Age":                        rng.randint(18, 30),
            "Gender":                     rng.choice(["Male", "Female"]),
            "Department":                 rng.choice(departments),
            "Attendance (%)":             att,
            "Midterm_Score":              mid,
            "Final_Score":                fin,
            "Assignments_Avg":            asg,
            "Quizzes_Avg":                quz,
            "Participation_Score":        float(np.clip(np.random.normal(7, 1.5), 1, 10)),
            "Projects_Score":             proj,
            "Study_Hours_per_Week":       float(np.clip(np.random.normal(15, 6), 0, 40)),
            "Stress_Level (1-10)":        float(np.clip(np.random.normal(5, 2), 1, 10)),
            "Sleep_Hours_per_Night":      float(np.clip(np.random.normal(7, 1.2), 3, 12)),
            "Extracurricular_Activities": rng.choice(["Yes", "No"]),
            "Internet_Access_at_Home":    rng.choice(["Yes", "No"]),
            "Parent_Education_Level":     rng.choice(["High School", "Bachelor", "Master", "PhD"]),
            "Family_Income_Level":        rng.choice(["Low", "Medium", "High"]),
            "Total_Score":                float(np.clip(total, 0, 100)),
        })
    return pd.DataFrame(rows)


def main():
    parser = argparse.ArgumentParser(description="EduStream — entrenamiento y exportación del modelo RF")
    parser.add_argument("--csv",        default='/app/data/Students Performance Dataset.csv')
    parser.add_argument("--out",        default="/app/data")
    parser.add_argument("--estimators", type=int, default=200)
    parser.add_argument("--max-depth",  type=int, default=12)
    args = parser.parse_args()

    os.makedirs(args.out, exist_ok=True)

    if os.path.exists(args.csv):
        df = pd.read_csv(args.csv)
        log.info(f"Dataset cargado: {len(df)} filas desde {args.csv}")
    else:
        log.warning("CSV no encontrado. Generando 5000 filas sintéticas.")
        df = generate_synthetic(5000)
        df.to_csv(args.csv, index=False)
        log.info(f"Dataset sintético guardado en {args.csv}")

    X, y = prepare(df)
    log.info(f"Features: {X.shape} | Clases: {dict(zip(*np.unique(y, return_counts=True)))}")

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y)

    scaler = StandardScaler()
    scaler.fit(X_train)

    log.info(f"Entrenando Random Forest (n_estimators={args.estimators}, max_depth={args.max_depth})...")
    rf = RandomForestClassifier(
        n_estimators=args.estimators,
        max_depth=args.max_depth,
        random_state=42,
        n_jobs=-1,
        class_weight="balanced",
    )
    rf.fit(X_train, y_train)

    y_pred = rf.predict(X_test)
    acc    = accuracy_score(y_test, y_pred)
    log.info(f"Accuracy en test: {acc:.4f}")
    log.info("\n" + classification_report(y_test, y_pred,
        target_names=["Riesgo Alto", "Riesgo Medio", "Riesgo Bajo"]))

    model_path  = os.path.join(args.out, "model_rf.pkl")
    scaler_path = os.path.join(args.out, "scaler.pkl")
    feats_path  = os.path.join(args.out, "feature_cols.json")

    joblib.dump(rf,     model_path)
    joblib.dump(scaler, scaler_path)
    with open(feats_path, "w") as f:
        json.dump(FEATURE_COLS, f)

    log.info(f"Modelo exportado: {model_path}")
    log.info(f"Features exportadas: {feats_path}")
    log.info("Listo. El pipeline puede iniciarse.")


if __name__ == "__main__":
    main()
