import os
import time
from datetime import datetime, timezone, timedelta

import streamlit as st
import pandas as pd
import plotly.graph_objects as go
from pymongo import MongoClient

st.set_page_config(page_title="Alertas RT · EduStream", page_icon="🚨", layout="wide")

st.markdown("""
<style>
html,[class*="css"]{font-family:'Inter',sans-serif}
[data-testid="stAppViewContainer"]>.main{background:#0D1117}
.block-container{padding:1.5rem 2rem 2rem!important;max-width:1400px}
</style>
""", unsafe_allow_html=True)

MONGO_URI        = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB         = os.getenv("MONGO_DB",  "edustream")
REFRESH_INTERVAL = 10


@st.cache_resource
def get_mongo():
    return MongoClient(MONGO_URI)


def load_alerts(db, minutes: int = 30, dept_filter: str = "Todos",
                min_prob: float = 60.0, limit: int = 100):
    cutoff = (datetime.now(timezone.utc) - timedelta(minutes=minutes)).isoformat()
    query  = {"detected_at": {"$gte": cutoff}, "risk_prob": {"$gte": min_prob}}
    if dept_filter != "Todos":
        query["department"] = dept_filter
    docs = list(db.alerts.find(query, {"_id": 0}).sort("risk_prob", -1).limit(limit))
    return pd.DataFrame(docs) if docs else pd.DataFrame()


def load_departments(db):
    return sorted(db.risk_scores.distinct("department"))


# ── Layout ─────────────────────────────────────────────────────────────────────
st.markdown("""
<div style="display:flex;align-items:center;gap:12px;padding-bottom:1rem;border-bottom:1px solid #21262D;margin-bottom:1.5rem">
  <span style="font-size:2rem">🚨</span>
  <div>
    <h1 style="font-size:1.4rem;font-weight:600;color:#E6EDF3;margin:0">Alertas en Vivo</h1>
    <p style="font-size:0.8rem;color:#8B949E;margin:0">P(Riesgo Alto) ≥ umbral · Detectadas en streaming</p>
  </div>
</div>
""", unsafe_allow_html=True)

col_left, col_right = st.columns([6, 1])
with col_right:
    auto_refresh = st.toggle("Auto-refresh", value=True)

try:
    client = get_mongo()
    db     = client[MONGO_DB]

    with st.expander("🔍 Filtros", expanded=True):
        f1, f2, f3, f4 = st.columns(4)
        with f1:
            window_min = st.selectbox("Ventana temporal", [10, 30, 60, 120, 240], index=1,
                                      format_func=lambda x: f"Últimos {x} min")
        with f2:
            depts    = ["Todos"] + load_departments(db)
            sel_dept = st.selectbox("Departamento", depts)
        with f3:
            min_prob = st.slider("P(Riesgo Alto) mínimo (%)", 50, 100, 75, step=5)
        with f4:
            top_n = st.selectbox("Mostrar top", [50, 100, 200, "Todos"], index=1)

    df_alerts = load_alerts(
        db,
        minutes=window_min,
        dept_filter=sel_dept,
        min_prob=float(min_prob),
        limit=int(top_n) if top_n != "Todos" else 1000,
    )

    k1, k2, k3, k4 = st.columns(4)
    n_alerts = len(df_alerts)
    k1.metric("Alertas generadas", f"{n_alerts:,}")

    if n_alerts > 0 and "risk_prob" in df_alerts.columns:
        k2.metric("P(Riesgo Alto) promedio", f"{df_alerts['risk_prob'].mean():.1f}%")
        k3.metric("P(Riesgo Alto) máximo",   f"{df_alerts['risk_prob'].max():.1f}%")
        k4.metric("Departamentos afectados",
                  df_alerts["department"].nunique() if "department" in df_alerts.columns else 0)
    else:
        k2.metric("P(Riesgo Alto) promedio", "—")
        k3.metric("P(Riesgo Alto) máximo",   "—")
        k4.metric("Departamentos afectados", "—")

    st.markdown("<br>", unsafe_allow_html=True)

    if n_alerts == 0:
        st.success("✅ Sin alertas activas en la ventana temporal seleccionada.")
    else:
        display_cols = [c for c in ["student_id", "department", "risk_label", "risk_prob", "detected_at"]
                        if c in df_alerts.columns]
        df_show = df_alerts[display_cols].copy()
        if "detected_at" in df_show.columns:
            df_show["detected_at"] = df_show["detected_at"].str[:19]

        def color_riesgo(val):
            if val == "Riesgo Alto":  return "color: #EF4444; font-weight: 600"
            if val == "Riesgo Medio": return "color: #F59E0B; font-weight: 600"
            return "color: #10B981; font-weight: 600"

        styled = df_show.style
        if "risk_label" in df_show.columns:
            styled = styled.map(color_riesgo, subset=["risk_label"])
        if "risk_prob" in df_show.columns:
            styled = styled.format({"risk_prob": "{:.1f}%"})

        st.dataframe(styled, use_container_width=True, height=400, hide_index=True)

        c1, c2 = st.columns(2)
        with c1:
            top20 = df_alerts.head(20).copy() if "risk_prob" in df_alerts.columns else pd.DataFrame()
            if len(top20) > 0:
                top20["label"] = "ID-" + top20["student_id"].astype(str)
                fig = go.Figure(go.Bar(
                    x=top20["risk_prob"].values[::-1],
                    y=top20["label"].values[::-1],
                    orientation="h",
                    marker_color="#EF4444",
                    text=[f"{v:.1f}%" for v in top20["risk_prob"].values[::-1]],
                    textposition="outside",
                    textfont=dict(size=9, color="#C9D1D9"),
                ))
                fig.update_layout(
                    title=dict(text="Top 20 · P(Riesgo Alto)", font=dict(color="#C9D1D9", size=12)),
                    plot_bgcolor="#0D1117", paper_bgcolor="#161B22",
                    font=dict(color="#8B949E", size=10),
                    xaxis=dict(range=[0, 115], gridcolor="#21262D",
                               tickfont=dict(color="#8B949E"), title="%"),
                    yaxis=dict(tickfont=dict(color="#C9D1D9", size=9)),
                    margin=dict(l=10, r=70, t=50, b=30),
                    height=400,
                )
                st.plotly_chart(fig, use_container_width=True)

        with c2:
            if "department" in df_alerts.columns and n_alerts > 0:
                dept_cnt = df_alerts["department"].value_counts().reset_index()
                dept_cnt.columns = ["Departamento", "Alertas"]
                fig2 = go.Figure(go.Bar(
                    x=dept_cnt["Departamento"], y=dept_cnt["Alertas"],
                    marker_color="#F59E0B",
                ))
                fig2.update_layout(
                    title=dict(text="Alertas por departamento", font=dict(color="#C9D1D9", size=12)),
                    plot_bgcolor="#0D1117", paper_bgcolor="#161B22",
                    font=dict(color="#8B949E", size=10),
                    xaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E")),
                    yaxis=dict(gridcolor="#21262D", tickfont=dict(color="#8B949E")),
                    margin=dict(l=40, r=10, t=50, b=50),
                    height=300,
                )
                st.plotly_chart(fig2, use_container_width=True)

        csv_data = df_show.to_csv(index=False).encode("utf-8")
        st.download_button(
            "⬇️ Exportar CSV",
            csv_data,
            f"alertas_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
            "text/csv",
        )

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
