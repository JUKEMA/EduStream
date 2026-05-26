import os
from datetime import datetime, timezone, timedelta

import streamlit as st
from pymongo import MongoClient
from kafka.admin import KafkaAdminClient

st.set_page_config(page_title="Pipeline Status · EduStream", page_icon="⚙", layout="wide")

st.markdown("""
<style>
html,[class*="css"]{font-family:'Inter',sans-serif}
[data-testid="stAppViewContainer"]>.main{background:#0D1117}
.block-container{padding:1.5rem 2rem 2rem!important;max-width:1400px}
.status-ok  {color:#10B981;font-weight:700}
.status-err {color:#EF4444;font-weight:700}
</style>
""", unsafe_allow_html=True)

MONGO_URI  = os.getenv("MONGO_URI",  "mongodb://localhost:27017")
MONGO_DB   = os.getenv("MONGO_DB",   "edustream")
KAFKA_BOOT = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")

st.markdown("""
<div style="display:flex;align-items:center;gap:12px;padding-bottom:1rem;border-bottom:1px solid #21262D;margin-bottom:1.5rem">
  <span style="font-size:2rem">⚙</span>
  <div>
    <h1 style="font-size:1.4rem;font-weight:600;color:#E6EDF3;margin:0">Estado del Pipeline</h1>
    <p style="font-size:0.8rem;color:#8B949E;margin:0">Kafka · MongoDB · Throughput</p>
  </div>
</div>
""", unsafe_allow_html=True)


def check_mongo(uri, db_name):
    try:
        client = MongoClient(uri, serverSelectionTimeoutMS=3000)
        client.server_info()
        db = client[db_name]
        stats = {
            "events":      db.events.estimated_document_count(),
            "risk_scores": db.risk_scores.estimated_document_count(),
            "alerts":      db.alerts.estimated_document_count(),
            "metrics_agg": db.metrics_agg.estimated_document_count(),
        }
        client.close()
        return True, stats
    except Exception as e:
        return False, str(e)


def check_kafka(bootstrap):
    try:
        admin  = KafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=3000)
        topics = admin.list_topics()
        admin.close()
        return True, list(topics)
    except Exception as e:
        return False, str(e)


def throughput_stats(db):
    now = datetime.now(timezone.utc)
    return {
        label: db.events.count_documents({"batch_ts": {"$gte": cutoff.isoformat()}})
        for label, cutoff in {
            "1 min":  now - timedelta(minutes=1),
            "5 min":  now - timedelta(minutes=5),
            "1 hora": now - timedelta(hours=1),
        }.items()
    }


col1, col2 = st.columns(2)

with col1:
    st.subheader("🗄 MongoDB")
    mongo_ok, mongo_data = check_mongo(MONGO_URI, MONGO_DB)
    if mongo_ok:
        st.markdown('<span class="status-ok">● ONLINE</span>', unsafe_allow_html=True)
        st.markdown(f"`{MONGO_URI}` · DB: `{MONGO_DB}`")
        for coll, n in mongo_data.items():
            st.markdown(f"- `{coll}`: **{n:,}** documentos")
    else:
        st.markdown('<span class="status-err">● OFFLINE</span>', unsafe_allow_html=True)
        st.error(mongo_data)

with col2:
    st.subheader("📨 Kafka")
    kafka_ok, kafka_data = check_kafka(KAFKA_BOOT)
    if kafka_ok:
        st.markdown('<span class="status-ok">● ONLINE</span>', unsafe_allow_html=True)
        st.markdown(f"`{KAFKA_BOOT}`")
        if isinstance(kafka_data, list):
            edustream_topics = [t for t in kafka_data if "academic" in t.lower()]
            other_topics     = [t for t in kafka_data if "academic" not in t.lower()]
            if edustream_topics:
                for t in edustream_topics:
                    st.markdown(f"- `{t}` ✓")
            if other_topics:
                with st.expander(f"Otros topics ({len(other_topics)})"):
                    for t in other_topics:
                        st.markdown(f"- `{t}`")
    else:
        st.markdown('<span class="status-err">● OFFLINE</span>', unsafe_allow_html=True)
        st.error(kafka_data)

st.markdown("---")
st.subheader("⚡ Throughput")

if mongo_ok and isinstance(mongo_data, dict):
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=3000)
        db     = client[MONGO_DB]
        stats  = throughput_stats(db)
        client.close()

        t1, t2, t3 = st.columns(3)
        t1.metric("Último 1 min",  f"{stats.get('1 min',  0):,}")
        t2.metric("Últimos 5 min", f"{stats.get('5 min',  0):,}")
        t3.metric("Última 1 hora", f"{stats.get('1 hora', 0):,}")
        st.metric("Velocidad promedio", f"{stats.get('1 min', 0) / 60:.2f} eventos/seg")
    except Exception as e:
        st.warning(f"No se pudo calcular throughput: {e}")

st.markdown("---")
with st.expander("Comandos útiles"):
    st.code("""# Levantar el pipeline
docker compose up --build -d

# Ver logs por servicio
docker compose logs -f producer
docker compose logs -f spark-processor

# Estado de contenedores
docker compose ps

# Consultar MongoDB
docker exec -it edustream-mongodb mongosh edustream
> db.events.countDocuments()
> db.alerts.countDocuments()

# Detener (conserva datos)
docker compose down

# Detener y borrar todo
docker compose down -v
""", language="bash")

st.markdown(
    f'<p style="font-size:0.75rem;color:#6E7681;text-align:right">'
    f'Comprobación: {datetime.now().strftime("%H:%M:%S")}</p>',
    unsafe_allow_html=True,
)
