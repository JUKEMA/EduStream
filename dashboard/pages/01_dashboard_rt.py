import os
import time
from datetime import datetime, timezone, timedelta

import streamlit as st
import pandas as pd
import plotly.graph_objects as go
import plotly.express as px
from pymongo import MongoClient

st.set_page_config(page_title="Dashboard RT · EduStream", page_icon="🔴", layout="wide")

st.markdown("""
<style>
html,[class*="css"]{font-family:'Inter',sans-serif}
[data-testid="stAppViewContainer"]>.main{background:#0D1117}
.block-container{padding:1.5rem 2rem 2rem!important;max-width:1400px}
h1,h2,h3{color:#E6EDF3}
</style>
""", unsafe_allow_html=True)

MONGO_URI        = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB         = os.getenv("MONGO_DB",  "edustream")
REFRESH_INTERVAL = 10
RIESGO_COLORS    = {"Riesgo Alto": "#EF4444", "Riesgo Medio": "#F59E0B", "Riesgo Bajo": "#10B981"}


@st.cache_resource
def get_mongo():
    return MongoClient(MONGO_URI)


def load_kpis(db):
    now            = datetime.now(timezone.utc)
    five_min_ago   = (now - timedelta(minutes=5)).isoformat()
    thirty_min_ago = (now - timedelta(minutes=30)).isoformat()
    one_min_ago    = (now - timedelta(minutes=1)).isoformat()

    total_monitored = db.events.estimated_document_count()
    total_students  = db.risk_scores.estimated_document_count()
    n_alto  = db.risk_scores.count_documents({"risk_pred": 0})
    n_medio = db.risk_scores.count_documents({"risk_pred": 1})
    n_bajo  = db.risk_scores.count_documents({"risk_pred": 2})

    recent_alto  = db.events.count_documents({"risk_pred": 0, "batch_ts": {"$gte": five_min_ago}})
    recent_total = db.events.count_documents({"batch_ts": {"$gte": five_min_ago}})
    pct_alto_recent = round(recent_alto / recent_total * 100, 1) if recent_total > 0 else 0

    alerts_30m  = db.alerts.count_documents({"detected_at": {"$gte": thirty_min_ago}})
    evts_last_m = db.events.count_documents({"batch_ts": {"$gte": one_min_ago}})

    return {
        "total_monitored":  total_monitored,
        "total_students":   total_students,
        "n_alto":  n_alto,
        "n_medio": n_medio,
        "n_bajo":  n_bajo,
        "pct_alto":         round(n_alto  / total_students * 100, 1) if total_students else 0,
        "pct_medio":        round(n_medio / total_students * 100, 1) if total_students else 0,
        "pct_bajo":         round(n_bajo  / total_students * 100, 1) if total_students else 0,
        "pct_alto_recent":  pct_alto_recent,
        "alerts_30m":       alerts_30m,
        "eps":              round(evts_last_m / 60, 2),
    }


def load_trend(db, minutes: int = 30):
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
    pipeline = [
        {"$match": {"batch_ts": {"$gte": cutoff}}},
        {"$group": {
            "_id":   "$batch_ts",
            "total": {"$sum": 1},
            "alto":  {"$sum": {"$cond": [{"$eq": ["$risk_pred", 0]}, 1, 0]}},
        }},
        {"$sort":  {"_id": 1}},
        {"$limit": 60},
    ]
    docs = list(db.events.aggregate(pipeline))
    if not docs:
        return pd.DataFrame(columns=["ts", "pct_alto"])
    rows = [{"ts": d["_id"][:19], "pct_alto": round(d["alto"] / d["total"] * 100, 1) if d["total"] else 0}
            for d in docs]
    return pd.DataFrame(rows)


def load_dept_dist(db):
    pipeline = [{"$group": {"_id": {"dept": "$department", "label": "$risk_label"}, "n": {"$sum": 1}}}]
    docs = list(db.risk_scores.aggregate(pipeline))
    if not docs:
        return pd.DataFrame()
    return pd.DataFrame([{"Department": d["_id"]["dept"], "Riesgo": d["_id"]["label"], "n": d["n"]}
                         for d in docs])


# ── Layout ─────────────────────────────────────────────────────────────────────
st.markdown("""
<div style="display:flex;align-items:center;gap:12px;padding-bottom:1rem;border-bottom:1px solid #21262D;margin-bottom:1.5rem">
  <span style="font-size:2rem">🔴</span>
  <div>
    <h1 style="font-size:1.4rem;font-weight:600;color:#E6EDF3;margin:0">Dashboard en Tiempo Real</h1>
    <p style="font-size:0.8rem;color:#8B949E;margin:0">Actualización cada 10 segundos · MongoDB</p>
  </div>
</div>
""", unsafe_allow_html=True)

col_left, col_right = st.columns([6, 1])
with col_right:
    auto_refresh = st.toggle("Auto-refresh", value=True)

try:
    client = get_mongo()
    db     = client[MONGO_DB]
    kpis   = load_kpis(db)

    k1, k2, k3, k4, k5, k6 = st.columns(6)
    k1.metric("Eventos totales",          f"{kpis['total_monitored']:,}")
    k2.metric("Estudiantes monitoreados", f"{kpis['total_students']:,}")
    k3.metric("🔴 Riesgo Alto",  f"{kpis['n_alto']:,}",  f"{kpis['pct_alto']}%",  delta_color="inverse")
    k4.metric("🟡 Riesgo Medio", f"{kpis['n_medio']:,}", f"{kpis['pct_medio']}%")
    k5.metric("🟢 Riesgo Bajo",  f"{kpis['n_bajo']:,}",  f"{kpis['pct_bajo']}%")
    k6.metric("⚡ Eventos/seg",  f"{kpis['eps']}")

    st.markdown("<br>", unsafe_allow_html=True)

    c1, c2 = st.columns([3, 2])

    with c1:
        trend_df = load_trend(db, minutes=30)
        if len(trend_df) > 1:
            fig = go.Figure()
            fig.add_trace(go.Scatter(
                x=trend_df["ts"], y=trend_df["pct_alto"],
                mode="lines+markers",
                line=dict(color="#EF4444", width=2),
                marker=dict(size=4),
                fill="tozeroy",
                fillcolor="rgba(239,68,68,0.1)",
                name="% Riesgo Alto",
            ))
            fig.update_layout(
                title=dict(text="Tendencia — % Riesgo Alto (últimos 30 min)",
                           font=dict(color="#C9D1D9", size=12)),
                plot_bgcolor="#0D1117", paper_bgcolor="#161B22",
                font=dict(color="#8B949E", size=10),
                xaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E"), title="Batch"),
                yaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E"), title="%", range=[0, 100]),
                margin=dict(l=50, r=20, t=50, b=60),
                height=300, showlegend=False,
            )
            st.plotly_chart(fig, use_container_width=True)
        else:
            st.info("Esperando datos del pipeline...")

    with c2:
        values = [kpis["n_alto"], kpis["n_medio"], kpis["n_bajo"]]
        if sum(values) > 0:
            fig2 = go.Figure(go.Pie(
                labels=["Riesgo Alto", "Riesgo Medio", "Riesgo Bajo"],
                values=values,
                hole=0.55,
                marker=dict(colors=["#EF4444", "#F59E0B", "#10B981"]),
                textinfo="percent+label",
                textfont=dict(size=11, color="#C9D1D9"),
            ))
            fig2.update_layout(
                title=dict(text="Distribución actual", font=dict(color="#C9D1D9", size=12)),
                paper_bgcolor="#161B22",
                font=dict(color="#8B949E"),
                legend=dict(bgcolor="#161B22", font=dict(color="#C9D1D9")),
                margin=dict(l=20, r=20, t=50, b=20),
                height=300,
            )
            st.plotly_chart(fig2, use_container_width=True)

    dept_df = load_dept_dist(db)
    if len(dept_df) > 0:
        fig3 = px.bar(
            dept_df, x="Department", y="n", color="Riesgo",
            color_discrete_map=RIESGO_COLORS,
            barmode="stack",
            labels={"n": "Estudiantes", "Department": "Departamento", "Riesgo": "Nivel"},
        )
        fig3.update_layout(
            title=dict(text="Distribución por departamento (estado actual)",
                       font=dict(color="#C9D1D9", size=12)),
            plot_bgcolor="#0D1117", paper_bgcolor="#161B22",
            font=dict(color="#8B949E", size=10),
            xaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E")),
            yaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E")),
            legend=dict(bgcolor="#161B22", bordercolor="#21262D", font=dict(color="#C9D1D9", size=10)),
            margin=dict(l=40, r=10, t=50, b=50),
            height=280,
        )
        st.plotly_chart(fig3, use_container_width=True)

    st.markdown(
        f'<p style="font-size:0.75rem;color:#6E7681;text-align:right">'
        f'Última actualización: {datetime.now().strftime("%H:%M:%S")}</p>',
        unsafe_allow_html=True,
    )

    if auto_refresh:
        time.sleep(REFRESH_INTERVAL)
        st.rerun()

except Exception as e:
    st.error(f"Error conectando a MongoDB: {e}")
    st.info("Verifica que MongoDB esté activo: `docker compose up mongodb`")
