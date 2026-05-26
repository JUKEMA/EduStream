import os
from datetime import datetime, timezone, timedelta

import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from pymongo import MongoClient

st.set_page_config(page_title="Análisis Histórico · EduStream", page_icon="📊", layout="wide")

st.markdown("""
<style>
html,[class*="css"]{font-family:'Inter',sans-serif}
[data-testid="stAppViewContainer"]>.main{background:#0D1117}
.block-container{padding:1.5rem 2rem 2rem!important;max-width:1400px}
</style>
""", unsafe_allow_html=True)

MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB  = os.getenv("MONGO_DB",  "edustream")


@st.cache_resource
def get_mongo():
    return MongoClient(MONGO_URI)


st.markdown("""
<div style="display:flex;align-items:center;gap:12px;padding-bottom:1rem;border-bottom:1px solid #21262D;margin-bottom:1.5rem">
  <span style="font-size:2rem">📊</span>
  <div>
    <h1 style="font-size:1.4rem;font-weight:600;color:#E6EDF3;margin:0">Análisis Histórico</h1>
    <p style="font-size:0.8rem;color:#8B949E;margin:0">Tendencias acumuladas · Métricas por departamento</p>
  </div>
</div>
""", unsafe_allow_html=True)

try:
    client   = get_mongo()
    db       = client[MONGO_DB]
    window_h = st.selectbox("Ventana de análisis", [1, 3, 6, 12, 24], index=1,
                            format_func=lambda x: f"Últimas {x} hora{'s' if x > 1 else ''}")
    cutoff   = (datetime.now(timezone.utc) - timedelta(hours=window_h)).isoformat()

    pipeline = [
        {"$match": {"window_start": {"$gte": cutoff}}},
        {"$group": {
            "_id":       "$window_start",
            "n_eventos": {"$sum": "$n_events"},
            "n_alto":    {"$sum": "$n_alto"},
            "n_medio":   {"$sum": "$n_medio"},
            "n_bajo":    {"$sum": "$n_bajo"},
        }},
        {"$sort":  {"_id": 1}},
        {"$limit": 500},
    ]
    agg_docs = list(db.metrics_agg.aggregate(pipeline))

    if agg_docs:
        df_agg = pd.DataFrame(agg_docs).rename(columns={"_id": "ts"})
        df_agg["total"]     = df_agg["n_alto"] + df_agg["n_medio"] + df_agg["n_bajo"]
        df_agg["pct_alto"]  = (df_agg["n_alto"]  / df_agg["total"].replace(0, 1) * 100).round(1)
        df_agg["pct_medio"] = (df_agg["n_medio"] / df_agg["total"].replace(0, 1) * 100).round(1)
        df_agg["pct_bajo"]  = (df_agg["n_bajo"]  / df_agg["total"].replace(0, 1) * 100).round(1)
        df_agg["ts"]        = df_agg["ts"].str[:19]

        fig = go.Figure()
        for label, col_name, color in [
            ("Riesgo Alto",  "pct_alto",  "#EF4444"),
            ("Riesgo Medio", "pct_medio", "#F59E0B"),
            ("Riesgo Bajo",  "pct_bajo",  "#10B981"),
        ]:
            fig.add_trace(go.Scatter(
                x=df_agg["ts"], y=df_agg[col_name],
                name=label, mode="lines",
                line=dict(color=color, width=2),
            ))

        fig.update_layout(
            title=dict(text=f"Tendencia por nivel de riesgo ({window_h}h)",
                       font=dict(color="#C9D1D9", size=12)),
            plot_bgcolor="#0D1117", paper_bgcolor="#161B22",
            font=dict(color="#8B949E", size=10),
            xaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E")),
            yaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E"), title="%", range=[0, 100]),
            legend=dict(bgcolor="#161B22", bordercolor="#21262D", font=dict(color="#C9D1D9")),
            margin=dict(l=50, r=20, t=50, b=80),
            height=300,
        )
        st.plotly_chart(fig, use_container_width=True)

        fig2 = go.Figure(go.Bar(x=df_agg["ts"], y=df_agg["n_eventos"], marker_color="#58A6FF"))
        fig2.update_layout(
            title=dict(text="Throughput — eventos por micro-batch", font=dict(color="#C9D1D9", size=12)),
            plot_bgcolor="#0D1117", paper_bgcolor="#161B22",
            font=dict(color="#8B949E", size=10),
            xaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E", size=8)),
            yaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E"), title="Eventos"),
            margin=dict(l=50, r=20, t=50, b=80),
            height=200,
        )
        st.plotly_chart(fig2, use_container_width=True)

    else:
        st.info("Sin datos en el período seleccionado. El pipeline debe estar corriendo.")

    st.markdown("---")
    st.subheader("Métricas por departamento")

    dept_pipeline = [
        {"$match": {"window_start": {"$gte": cutoff}}},
        {"$group": {
            "_id":        "$department",
            "n_events":   {"$sum": "$n_events"},
            "n_alto":     {"$sum": "$n_alto"},
            "n_medio":    {"$sum": "$n_medio"},
            "n_bajo":     {"$sum": "$n_bajo"},
            "avg_p_alto": {"$avg": "$avg_p_alto"},
        }},
        {"$sort": {"n_alto": -1}},
    ]
    dept_docs = list(db.metrics_agg.aggregate(dept_pipeline))

    if dept_docs:
        df_dept = pd.DataFrame(dept_docs).rename(columns={"_id": "Departamento"})
        df_dept["total"]         = df_dept["n_alto"] + df_dept["n_medio"] + df_dept["n_bajo"]
        df_dept["% Riesgo Alto"] = (df_dept["n_alto"]  / df_dept["total"].replace(0, 1) * 100).round(1)
        df_dept["P(Alto) Prom."] = df_dept["avg_p_alto"].round(1)

        show_cols = [c for c in ["Departamento", "n_events", "n_alto", "n_medio", "n_bajo",
                                 "% Riesgo Alto", "P(Alto) Prom."] if c in df_dept.columns]
        st.dataframe(
            df_dept[show_cols].style.format({"% Riesgo Alto": "{:.1f}%", "P(Alto) Prom.": "{:.1f}%"}),
            use_container_width=True,
            hide_index=True,
        )

except Exception as e:
    st.error(f"Error: {e}")
    st.info("Verifica que MongoDB y el pipeline estén activos.")
