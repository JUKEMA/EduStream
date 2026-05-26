import streamlit as st

st.set_page_config(
    page_title="EduStream · Monitoreo RT",
    page_icon="🎓",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
html, [class*="css"] { font-family: 'Inter', sans-serif; }
[data-testid="stAppViewContainer"] > .main { background: #0D1117; }
[data-testid="stSidebar"] { background: #161B22; border-right: 1px solid #21262D; }
.block-container { padding: 1.5rem 2rem 2rem !important; max-width: 1400px; }
[data-testid="stSidebarNav"] a { color: #C9D1D9 !important; }
[data-testid="stSidebarNav"] a:hover { color: #58A6FF !important; }
h1, h2, h3 { color: #E6EDF3; }
p, li { color: #8B949E; }
::-webkit-scrollbar { width: 6px; }
::-webkit-scrollbar-track { background: #0D1117; }
::-webkit-scrollbar-thumb { background: #30363D; border-radius: 3px; }
</style>
""", unsafe_allow_html=True)

with st.sidebar:
    st.markdown("""
    <div style="text-align:center; padding: 1rem 0 0.5rem">
      <div style="font-size:2.5rem">🎓</div>
      <div style="font-size:1.1rem; font-weight:700; color:#E6EDF3">EduStream</div>
      <div style="font-size:0.7rem; color:#58A6FF; letter-spacing:1px">MONITOREO EN TIEMPO REAL</div>
    </div>
    <hr style="border-color:#21262D; margin: 0.5rem 0 1rem"/>
    """, unsafe_allow_html=True)

st.markdown("""
<div style="padding: 2rem 0 1rem">
  <h1 style="font-size:2rem; margin:0">EduStream</h1>
  <p style="font-size:1rem; color:#58A6FF; margin:0.25rem 0 1.5rem">
    Pipeline Big Data · Monitoreo de Riesgo Académico en Tiempo Real
  </p>
</div>
""", unsafe_allow_html=True)

col1, col2 = st.columns(2)

with col1:
    st.markdown("""
    <div style="background:#161B22; border:1px solid #21262D; border-radius:10px; padding:1.5rem; margin-bottom:1rem">
      <h3 style="color:#E6EDF3; margin-top:0">🔴 Dashboard en Tiempo Real</h3>
      <p>KPIs globales, alertas activas y tendencias. Se actualiza cada 10 segundos desde MongoDB.</p>
    </div>
    """, unsafe_allow_html=True)

    st.markdown("""
    <div style="background:#161B22; border:1px solid #21262D; border-radius:10px; padding:1.5rem">
      <h3 style="color:#E6EDF3; margin-top:0">🚨 Alertas en Vivo</h3>
      <p>Estudiantes con P(Riesgo Alto) ≥ 75% detectados en los últimos 30 minutos.</p>
    </div>
    """, unsafe_allow_html=True)

with col2:
    st.markdown("""
    <div style="background:#161B22; border:1px solid #21262D; border-radius:10px; padding:1.5rem; margin-bottom:1rem">
      <h3 style="color:#E6EDF3; margin-top:0">📊 Análisis Histórico</h3>
      <p>Tendencias de riesgo por departamento, distribución y métricas agregadas del pipeline.</p>
    </div>
    """, unsafe_allow_html=True)

    st.markdown("""
    <div style="background:#161B22; border:1px solid #21262D; border-radius:10px; padding:1.5rem">
      <h3 style="color:#E6EDF3; margin-top:0">⚙ Pipeline Status</h3>
      <p>Estado de Kafka, Spark y MongoDB. Throughput del sistema en tiempo real.</p>
    </div>
    """, unsafe_allow_html=True)

st.markdown("---")
st.markdown("""
<div style="background:#161B22; border:1px solid #30363D; border-radius:10px; padding:1rem 1.5rem">
  <h4 style="color:#E6EDF3; margin:0 0 0.5rem">Arquitectura</h4>
  <p style="margin:0; font-size:0.85rem">
    <strong style="color:#58A6FF">Producer</strong> →
    <strong style="color:#F59E0B">Kafka</strong> (academic_events) →
    <strong style="color:#10B981">Spark Structured Streaming</strong> (Random Forest) →
    <strong style="color:#8B5CF6">MongoDB</strong> →
    <strong style="color:#EF4444">Dashboard Streamlit</strong>
  </p>
  <p style="margin:0.5rem 0 0; font-size:0.8rem; color:#6E7681">
    5 000 estudiantes simulados · Micro-lotes cada 10 segundos · Alertas con P(Riesgo Alto) ≥ 75%
  </p>
</div>
""", unsafe_allow_html=True)
