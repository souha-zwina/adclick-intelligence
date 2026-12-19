import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st


st.set_page_config(
    page_title="AdClick Intelligence",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown(
    """
    <style>
      .stApp { background: #f4f7fb; color: #172238; }
      [data-testid="stHeader"] { background: rgba(244,247,251,.88); }
      .block-container { padding-top: 1.7rem; padding-bottom: 3rem; max-width: 1440px; }
      .hero { padding: 1.65rem 1.9rem; border-radius: 20px; color: white;
              background: linear-gradient(120deg,#122744 0%,#176b87 58%,#21a88b 100%);
              box-shadow: 0 12px 32px rgba(18,39,68,.16); margin-bottom: 1.25rem; }
      .hero h1 { color: white; font-size: 2.1rem; margin: 0; letter-spacing: -.03em; }
      .hero p { color: #d9f2f2; margin: .4rem 0 0; font-size: 1rem; }
      .section-title { color:#142b48; font-weight:700; font-size:1.15rem; margin:.35rem 0 .7rem; }
      div[data-testid="stMetric"] { background:white; border:1px solid #e4eaf1;
        padding:1rem 1.1rem; border-radius:15px; box-shadow:0 3px 12px rgba(20,43,72,.045); }
      div[data-testid="stMetricLabel"] p { color:#66768c; font-size:.86rem; }
      div[data-testid="stMetricValue"] { color:#142b48; }
      div[data-testid="stTabs"] button { font-weight:600; }
      .note { color:#687990; font-size:.86rem; }
      section[data-testid="stSidebar"] { background:#edf2f7; }
    </style>
    """,
    unsafe_allow_html=True,
)


def db_connect():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "postgres"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.getenv("POSTGRES_DB", "adclick"),
        user=os.getenv("POSTGRES_USER", "adclick"),
        password=os.getenv("POSTGRES_PASSWORD", "adclick_local_only"),
        connect_timeout=5,
    )


@st.cache_data(ttl=30, show_spinner=False)
def query_df(sql):
    conn = db_connect()
    try:
        return pd.read_sql_query(sql, conn)
    finally:
        conn.close()


def number(value):
    if pd.isna(value):
        return "—"
    return f"{int(value):,}".replace(",", " ")


def chart_layout(fig, height=330):
    fig.update_layout(
        height=height,
        margin=dict(l=12, r=12, t=18, b=12),
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font=dict(family="Arial, sans-serif", color="#53647a"),
        hoverlabel=dict(bgcolor="#142b48", font_color="white"),
    )
    fig.update_xaxes(showgrid=True, gridcolor="#e8edf3", zeroline=False)
    fig.update_yaxes(showgrid=False, zeroline=False)
    return fig


st.sidebar.markdown("### 📊 AdClick Intelligence")
st.sidebar.caption("Suivi du pipeline publicitaire")
if st.sidebar.button("↻ Actualiser les données", use_container_width=True):
    st.cache_data.clear()
    st.rerun()
st.sidebar.markdown("---")
st.sidebar.caption("Source : tables Spark publiées dans PostgreSQL")
st.sidebar.caption("Rafraîchissement automatique du cache : 30 s")

st.markdown(
    """
    <div class="hero">
      <h1>AdClick Intelligence</h1>
      <p>Vue d’ensemble des impressions, de la qualité des données et des prédictions.</p>
    </div>
    """,
    unsafe_allow_html=True,
)

try:
    summary_df = query_df("SELECT * FROM batch_summary LIMIT 1")
except (psycopg2.Error, pd.errors.DatabaseError):
    st.error("Connexion PostgreSQL impossible ou tables d’indicateurs absentes.")
    st.caption("Vérifiez le service postgres puis exécutez batch/indicators.py.")
    st.stop()

if summary_df.empty:
    st.warning("La table batch_summary est vide. Relancez le calcul des indicateurs Spark.")
    st.stop()

summary = summary_df.iloc[0]
rows = summary.get("rows", 0)
distinct = summary.get("distinct_events", 0)
clicks = summary.get("clicks", 0)
ctr = summary.get("ctr", 0.0)
dupes = max(int(rows or 0) - int(distinct or 0), 0)

k1, k2, k3, k4 = st.columns(4)
k1.metric("Impressions analysées", number(rows))
k2.metric("Clics réels", number(clicks))
k3.metric("Taux de clic · CTR", f"{float(ctr or 0):.2%}")
k4.metric("Événements répétés", number(dupes), help="L’analyse utilise la copie dédupliquée par event_id.")

st.caption(
    f"Source analytique dédupliquée · IDs {number(summary.get('min_event_id'))} à "
    f"{number(summary.get('max_event_id'))} · mis à jour depuis PostgreSQL"
)

overview_tab, quality_tab, predictions_tab = st.tabs(
    ["Vue d’ensemble", "Qualité des données", "Prédictions"]
)

with overview_tab:
    left, right = st.columns([1, 1.35], gap="large")
    with left:
        st.markdown('<div class="section-title">Impressions par partition Kafka</div>', unsafe_allow_html=True)
        try:
            partitions = query_df(
                "SELECT kafka_partition, count FROM batch_by_partition ORDER BY kafka_partition"
            )
            if not partitions.empty:
                partitions["partition"] = partitions["kafka_partition"].astype(str).map(lambda x: "Partition " + x)
                fig = px.pie(partitions, names="partition", values="count", hole=.62,
                             color_discrete_sequence=["#176b87", "#21a88b", "#f2b45b"])
                fig.update_traces(textposition="outside", textinfo="label+percent")
                st.plotly_chart(chart_layout(fig, 350), use_container_width=True)
            else:
                st.info("Aucune répartition par partition disponible.")
        except (psycopg2.Error, pd.errors.DatabaseError):
            st.info("Table de répartition indisponible. Recalculez les indicateurs.")

    with right:
        st.markdown('<div class="section-title">Taux de clic selon la valeur de I1</div>', unsafe_allow_html=True)
        try:
            ctr_i1 = query_df("SELECT i1_range, impressions, clicks, ctr FROM batch_ctr_by_i1_range")
            if not ctr_i1.empty:
                fig = px.bar(ctr_i1, x="i1_range", y="ctr", text=ctr_i1["ctr"].map(lambda x: f"{x:.1%}"),
                             hover_data={"impressions": True, "clicks": True, "ctr": ":.2%"},
                             color="ctr", color_continuous_scale=["#9ed9cf", "#176b87"])
                fig.update_traces(textposition="outside", cliponaxis=False)
                fig.update_yaxes(tickformat=".0%", title="CTR")
                fig.update_xaxes(title="Tranche I1")
                st.plotly_chart(chart_layout(fig, 350), use_container_width=True)
            else:
                st.info("Aucune statistique CTR par I1 disponible.")
        except (psycopg2.Error, pd.errors.DatabaseError):
            st.info("Table CTR par I1 indisponible. Recalculez les indicateurs.")

    st.markdown('<div class="section-title">Valeurs C1 avec le CTR le plus élevé</div>', unsafe_allow_html=True)
    try:
        ctr_c1 = query_df(
            'SELECT "C1" AS c1, impressions, clicks, ctr FROM batch_ctr_by_c1 ORDER BY ctr DESC LIMIT 12'
        )
        if not ctr_c1.empty:
            ctr_c1["c1"] = ctr_c1["c1"].astype(str).str.slice(0, 12)
            fig = px.bar(ctr_c1.sort_values("ctr"), x="ctr", y="c1", orientation="h",
                         color="ctr", color_continuous_scale=["#9ed9cf", "#176b87"],
                         hover_data={"impressions": True, "clicks": True, "ctr": ":.2%"})
            fig.update_xaxes(tickformat=".0%", title="CTR")
            fig.update_yaxes(title="Catégorie anonymisée C1")
            st.plotly_chart(chart_layout(fig, 390), use_container_width=True)
    except (psycopg2.Error, pd.errors.DatabaseError):
        st.info("Table CTR par C1 indisponible. Recalculez les indicateurs.")

with quality_tab:
    st.markdown('<div class="section-title">Taux de valeurs manquantes</div>', unsafe_allow_html=True)
    try:
        missing = query_df('SELECT "column", missing_rate FROM batch_missing ORDER BY missing_rate DESC')
        if not missing.empty:
            missing["missing_pct"] = missing["missing_rate"] * 100
            top_missing = missing.head(15).sort_values("missing_pct")
            fig = px.bar(top_missing, x="missing_pct", y="column", orientation="h",
                         color="missing_pct", color_continuous_scale=["#a8ddd1", "#e9a14a"])
            fig.update_xaxes(title="Valeurs manquantes (%)", ticksuffix="%", range=[0, 100])
            fig.update_yaxes(title="Variable")
            st.plotly_chart(chart_layout(fig, 440), use_container_width=True)
            st.dataframe(
                missing.rename(columns={"column": "Variable", "missing_rate": "Taux manquant"})
                       .assign(**{"Taux manquant": lambda d: d["Taux manquant"].map(lambda x: f"{x:.2%}")})
                       .head(40),
                hide_index=True,
                use_container_width=True,
            )
        else:
            st.info("Aucune donnée de qualité disponible.")
    except (psycopg2.Error, pd.errors.DatabaseError):
        st.info("Table des valeurs manquantes indisponible. Recalculez les indicateurs.")

    with st.expander("Statistiques des variables numériques"):
        try:
            numeric = query_df('SELECT "column", mean, min, max FROM batch_numeric_stats ORDER BY "column"')
            st.dataframe(numeric, hide_index=True, use_container_width=True)
        except (psycopg2.Error, pd.errors.DatabaseError):
            st.info("Statistiques numériques indisponibles.")

with predictions_tab:
    st.markdown('<div class="section-title">Suivi de l’inférence en streaming</div>', unsafe_allow_html=True)
    try:
        pred_summary = query_df(
            """SELECT COUNT(*) AS n, COUNT(DISTINCT event_id) AS distinct_n,
                      COALESCE(SUM(prediction), 0) AS predicted_clicks,
                      COALESCE(SUM(label), 0) AS real_clicks,
                      AVG(latency_seconds) AS avg_latency,
                      percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_seconds) AS p95_latency
               FROM predictions"""
        ).iloc[0]
        if int(pred_summary["n"]) == 0:
            st.info("La table predictions existe mais ne contient aucune prédiction.")
        else:
            a, b, c, d = st.columns(4)
            a.metric("Prédictions", number(pred_summary["n"]))
            b.metric("Clics prédits", number(pred_summary["predicted_clicks"]))
            c.metric("Latence moyenne", f"{float(pred_summary['avg_latency']):.2f} s")
            d.metric("Latence P95", f"{float(pred_summary['p95_latency']):.2f} s")

            confusion = query_df(
                "SELECT label, prediction, COUNT(*) AS n FROM predictions GROUP BY label, prediction ORDER BY label, prediction"
            )
            if not confusion.empty:
                matrix = confusion.pivot(index="label", columns="prediction", values="n").fillna(0)
                matrix = matrix.reindex(index=[0, 1], columns=[0, 1], fill_value=0)
                heat = go.Figure(data=go.Heatmap(
                    z=matrix.values,
                    x=["Prédit : non-clic", "Prédit : clic"],
                    y=["Réel : non-clic", "Réel : clic"],
                    text=matrix.values,
                    texttemplate="%{text}",
                    colorscale=[[0, "#dceeea"], [1, "#176b87"]],
                    showscale=False,
                ))
                st.markdown('<div class="section-title">Matrice de confusion</div>', unsafe_allow_html=True)
                st.plotly_chart(chart_layout(heat, 300), use_container_width=True)

            latency = query_df(
                "SELECT latency_seconds FROM predictions WHERE latency_seconds IS NOT NULL"
            )
            if not latency.empty:
                st.markdown('<div class="section-title">Distribution des latences</div>', unsafe_allow_html=True)
                fig = px.histogram(latency, x="latency_seconds", nbins=24,
                                   color_discrete_sequence=["#176b87"])
                fig.update_xaxes(title="Latence (secondes)")
                fig.update_yaxes(title="Nombre de prédictions")
                st.plotly_chart(chart_layout(fig, 280), use_container_width=True)

            recent = query_df(
                """SELECT event_id, label, prediction, click_probability, latency_seconds, kafka_partition
                   FROM predictions ORDER BY event_id DESC LIMIT 20"""
            )
            st.markdown('<div class="section-title">Prédictions récentes</div>', unsafe_allow_html=True)
            st.dataframe(recent, hide_index=True, use_container_width=True)
    except (psycopg2.errors.UndefinedTable, pd.errors.DatabaseError):
        st.info("La table predictions est absente ou indisponible. Lancez le prédicteur puis batch/check_predictions.py pour publier les résultats.")
    except psycopg2.Error as exc:
        st.warning("Les données d’inférence ne sont pas encore disponibles dans PostgreSQL.")
        st.caption(str(exc).splitlines()[0])

st.markdown("---")
st.caption("Projet pédagogique · CTR = clics réels / impressions · Les catégories C1 sont anonymisées.")
