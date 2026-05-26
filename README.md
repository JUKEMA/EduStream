# EduStream — Pipeline Big Data · Monitoreo de Riesgo Académico en Tiempo Real

## Estructura

```
EduStream_Project/
├── docker-compose.yml
├── data/
│   └── Students Performance Dataset.csv
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py
├── spark/
│   ├── Dockerfile
│   ├── requirements.txt
│   ├── entrypoint.sh
│   ├── spark_processor.py
│   └── train_and_export.py
├── dashboard/
│   ├── Dockerfile
│   ├── app.py
│   └── pages/
│       ├── 01_dashboard_rt.py
│       ├── 02_alertas_rt.py
│       ├── 03_analisis_historico.py
│       └── 04_pipeline_status.py
└── mongo/
    └── mongo-init.js
```

## Arquitectura

```
Producer → Kafka (academic_events) → Spark Structured Streaming → MongoDB → Streamlit
```

- **Producer:** lee el CSV de estudiantes, genera eventos JSON con variación aleatoria y los publica en Kafka a 2 eventos/seg.
- **Spark Processor:** consume el topic, aplica un modelo Random Forest para predecir nivel de riesgo académico (Alto / Medio / Bajo) y persiste los resultados en MongoDB.
- **Dashboard:** 4 páginas en Streamlit que se actualizan cada 10 segundos mostrando KPIs, alertas en vivo, análisis histórico y estado del pipeline.

## Requisitos

- Docker Desktop 24+ con **mínimo 6 GB de RAM asignados**
  - Docker Desktop → Settings → Resources → Memory
- Puertos disponibles: `8501`, `9092`, `27017`, `8080`, `7077`, `2181`

> **Apple Silicon (M1/M2/M3):** si Kafka no inicia, agrega `platform: linux/amd64` al servicio `kafka` en `docker-compose.yml`.

## Puesta en marcha

```bash
# 1. Descomprimir y entrar al directorio
unzip EduStream_Project.zip
cd EduStream_Project

# 2. Construir imágenes y levantar todos los servicios
docker compose up --build

# Para correr en segundo plano:
docker compose up --build -d
```

La primera vez tarda ~5–10 minutos (descarga de imágenes base + entrenamiento del modelo RF).

### Señales de que todo está listo

| Servicio | Mensaje esperado |
|---|---|
| kafka | `[KafkaServer] started` |
| kafka-init | `Topics created successfully` |
| mongodb | `Waiting for connections` |
| spark-processor | `Stream iniciado. Procesando cada 10 segundos...` |
| producer | `Enviados: 100 \| ...` |
| streamlit | `You can now view your Streamlit app` |

```bash
# Ver logs en tiempo real
docker compose logs -f spark-processor
docker compose logs -f producer
```

## Accesos

| Interfaz | URL |
|---|---|
| Dashboard principal | http://localhost:8501 |
| Spark Master UI | http://localhost:8080 |

## Operación

```bash
# Estado de los contenedores
docker compose ps

# Consultar MongoDB directamente
docker exec -it edustream-mongodb mongosh edustream
> db.events.countDocuments()
> db.risk_scores.countDocuments()
> db.alerts.countDocuments()

# Detener (conserva datos en MongoDB)
docker compose down

# Detener y limpiar todo (volúmenes incluidos)
docker compose down -v
```

## Solución de problemas

**`port is already allocated`** — algún proceso local usa uno de los puertos requeridos. Identificarlo y detenerlo, o cambiar el puerto en `docker-compose.yml`.

**`spark-processor` sale inmediatamente** — memoria insuficiente. Aumentar a 6 GB en Docker Desktop y volver a levantar.

**Dashboard muestra "Esperando datos del pipeline..."** — el `spark-processor` todavía está entrenando el modelo (tarda ~2–3 min). Esperar el mensaje `Stream iniciado` en sus logs.

**Kafka timeout en healthcheck (Mac Apple Silicon)** — agregar `platform: linux/amd64` al servicio `kafka` en `docker-compose.yml`.
