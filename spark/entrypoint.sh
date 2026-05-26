#!/bin/bash
set -e

if [ ! -f "/app/data/model_rf.pkl" ]; then
    echo "[entrypoint] Entrenando modelo Random Forest..."
    python3 /app/train_and_export.py \
        --csv "/app/data/Students Performance Dataset.csv" \
        --out /app/data
    echo "[entrypoint] Modelo exportado."
else
    echo "[entrypoint] Modelo encontrado en /app/data/model_rf.pkl"
fi

echo "[entrypoint] Iniciando Spark Structured Streaming..."
exec python /app/spark_processor.py
