import math
import os

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
import streamlit as st


def load_page_icon():
    """Icône de l'onglet : favicon.png (curseur) à côté de app.py ; emoji de secours si absent."""
    try:
        from pathlib import Path
        from PIL import Image
        return Image.open(Path(__file__).with_name("favicon.png"))
    except Exception:
        return "🖱️"


st.set_page_config(
    page_title="AdClick Intelligence",
    page_icon=load_page_icon(),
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

overview_tab, analysis_tab, quality_tab, models_tab, predictions_tab = st.tabs(
    ["Vue d’ensemble", "Analyse", "Qualité des données", "Modèles", "Prédictions"]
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

def safe_query(sql):
    try:
        return query_df(sql)
    except (psycopg2.Error, pd.errors.DatabaseError):
        return pd.DataFrame()


with analysis_tab:
    st.markdown('<div class="section-title">Ce que révèle l’analyse des données</div>', unsafe_allow_html=True)
    part_df = safe_query("SELECT kafka_partition, count FROM batch_by_partition")
    miss_df = safe_query('SELECT "column" AS col, missing_rate FROM batch_missing')
    i1_df = safe_query("SELECT i1_range, impressions, clicks, ctr FROM batch_ctr_by_i1_range ORDER BY i1_range")
    c1_df = safe_query('SELECT "C1" AS c1, impressions, clicks, ctr FROM batch_ctr_by_c1')
    num_df = safe_query('SELECT "column" AS col, mean, min, max FROM batch_numeric_stats')

    base_ctr = float(ctr or 0)
    notes = []
    if base_ctr > 0:
        notes.append(
            f"**Classes déséquilibrées.** {base_ctr:.1%} des impressions sont cliquées, soit environ "
            f"{(1 - base_ctr) / base_ctr:.1f} non-clics pour 1 clic. Un modèle qui ne prédit jamais de clic "
            f"aurait déjà {1 - base_ctr:.0%} d’exactitude : on juge donc les modèles sur l’AUC-PR, le rappel et le F1."
        )
    if not part_df.empty and part_df["count"].mean() > 0:
        spread = (part_df["count"].max() - part_df["count"].min()) / part_df["count"].mean()
        verdict = "équilibrée" if spread < 0.05 else "inégale"
        notes.append(
            f"**Ingestion {verdict}.** Les {len(part_df)} partitions Kafka reçoivent entre "
            f"{number(part_df['count'].min())} et {number(part_df['count'].max())} impressions "
            f"(écart de {spread:.1%} par rapport à la moyenne)."
        )
    if not miss_df.empty:
        complete = int((miss_df["missing_rate"] == 0).sum())
        high = miss_df[miss_df["missing_rate"] >= 0.4].sort_values("missing_rate", ascending=False)
        worst = ", ".join(f"{r.col} ({r.missing_rate:.1%})" for r in high.head(3).itertuples())
        notes.append(
            f"**Qualité des données.** {complete} variables sur {len(miss_df)} sont complètes ; "
            f"{len(high)} ont au moins 40 % de valeurs manquantes" + (f", surtout {worst}." if worst else ".")
        )
    if not i1_df.empty and base_ctr > 0:
        absent = i1_df[i1_df["i1_range"] == "manquant"]
        present = i1_df[i1_df["i1_range"] != "manquant"]
        if not absent.empty and present["impressions"].sum() > 0:
            ctr_absent = float(absent["clicks"].sum() / absent["impressions"].sum())
            ctr_present = float(present["clicks"].sum() / present["impressions"].sum())
            ratio = ctr_absent / ctr_present if ctr_present else float("nan")
            sens = "plus faible" if ratio < 1 else "plus élevé"
            notes.append(
                f"**L’absence de valeur est informative.** Quand I1 est manquant, le CTR est de {ctr_absent:.1%} "
                f"contre {ctr_present:.1%} quand il est renseigné (CTR {sens}, rapport {ratio:.2f})."
            )
    if not c1_df.empty:
        notes.append(
            f"**Variables catégorielles discriminantes.** Parmi les {len(c1_df)} valeurs de C1 les plus fréquentes, "
            f"le CTR varie de {c1_df['ctr'].min():.1%} à {c1_df['ctr'].max():.1%}."
        )
    if not num_df.empty:
        num_df = num_df[num_df["mean"] > 0].assign(ratio=lambda d: d["max"] / d["mean"])
        extreme = num_df[num_df["ratio"] > 100]
        if not num_df.empty:
            top = num_df.sort_values("ratio", ascending=False).iloc[0]
            notes.append(
                f"**Distributions très asymétriques.** {len(extreme)} variables numériques sur {len(num_df)} ont un "
                f"maximum supérieur à 100 fois leur moyenne (le plus extrême : {top['col']}, "
                f"×{number(top['ratio'])})."
            )
    if notes:
        st.markdown("\n".join(f"- {n}" for n in notes))
    else:
        st.info("Indicateurs batch indisponibles. Lancez batch/indicators.py puis actualisez la page.")

    # ------------------------------------------------------------------ les six indicateurs batch
    st.markdown("---")
    st.markdown('<div class="section-title">Les six indicateurs batch</div>', unsafe_allow_html=True)
    st.caption("Calculés par Spark SQL sur la copie dédupliquée de l’archive HDFS, publiés dans PostgreSQL "
               "(batch_summary, batch_by_partition, batch_missing, batch_numeric_stats, batch_ctr_by_c1, "
               "batch_ctr_by_i1_range).")
    teal, green, amber, slate = "#176b87", "#21a88b", "#e9a14a", "#9ed9cf"

    # --- 1. Résumé global
    st.markdown('<div class="section-title">1 · Résumé global (batch_summary)</div>', unsafe_allow_html=True)
    s1, s2 = st.columns([1, 1.4], gap="large")
    with s1:
        n_rows, n_clicks = int(rows or 0), int(clicks or 0)
        if n_rows > 0:
            donut = px.pie(names=["Clic", "Pas de clic"], values=[n_clicks, n_rows - n_clicks], hole=.62,
                           color_discrete_sequence=[teal, slate])
            donut.update_traces(textinfo="label+percent", textposition="outside")
            donut.update_layout(showlegend=False)
            st.plotly_chart(chart_layout(donut, 300), use_container_width=True)
    with s2:
        a1, a2 = st.columns(2)
        a1.metric("Impressions", number(rows))
        a2.metric("Événements distincts", number(distinct))
        a3, a4 = st.columns(2)
        a3.metric("Clics", number(clicks))
        a4.metric("Plage des identifiants", f"{number(summary.get('min_event_id'))} – {number(summary.get('max_event_id'))}")
        if n_clicks > 0:
            st.caption(f"Lecture : environ {(n_rows - n_clicks) / n_clicks:.1f} non-clics pour 1 clic ; "
                       f"l’analyse porte sur une ligne par événement ({number(dupes)} répétition(s) dans cette copie).")

    # --- 2. Répartition par partition
    st.markdown('<div class="section-title">2 · Répartition par partition Kafka (batch_by_partition)</div>',
                unsafe_allow_html=True)
    if not part_df.empty:
        p1, p2 = st.columns(2, gap="large")
        pm = part_df["count"].mean()
        pdf = part_df.assign(partition=part_df["kafka_partition"].astype(str).map(lambda x: "Partition " + x),
                             ecart=(part_df["count"] / pm - 1) * 100)
        with p1:
            fig = px.bar(pdf, x="partition", y="count", text=pdf["count"].map(number),
                         color_discrete_sequence=[teal])
            fig.add_hline(y=pm, line_dash="dash", line_color=amber)
            fig.update_traces(textposition="outside", cliponaxis=False)
            fig.update_yaxes(title="Impressions (tirets : moyenne)", range=[0, pdf["count"].max() * 1.15])
            fig.update_xaxes(title="")
            st.plotly_chart(chart_layout(fig, 320), use_container_width=True)
        with p2:
            fig = px.bar(pdf, x="partition", y="ecart", text=pdf["ecart"].map(lambda x: f"{x:+.2f} %"),
                         color_discrete_sequence=[green])
            fig.update_traces(textposition="outside", cliponaxis=False)
            fig.update_yaxes(title="Écart à la moyenne (%)", range=[-5, 5])
            fig.update_xaxes(title="")
            st.plotly_chart(chart_layout(fig, 320), use_container_width=True)
        st.caption("Lecture : un écart proche de 0 % montre que le partitionnement de Kafka répartit la charge "
                   "uniformément, donc que le travail se distribue bien entre les tâches Spark.")

    # --- 3. Valeurs manquantes
    st.markdown('<div class="section-title">3 · Valeurs manquantes (batch_missing)</div>', unsafe_allow_html=True)
    if not miss_df.empty:
        md = miss_df.assign(
            groupe=miss_df["col"].map(lambda c: "Numérique (I)" if str(c).startswith("I") else "Catégorielle (C)"),
            pct=miss_df["missing_rate"] * 100,
        ).sort_values("pct", ascending=False)
        m1, m2 = st.columns([2.2, 1], gap="large")
        with m1:
            fig = px.bar(md, x="col", y="pct", color="groupe",
                         color_discrete_map={"Numérique (I)": teal, "Catégorielle (C)": amber})
            fig.add_hline(y=40, line_dash="dash", line_color="#c0392b",
                          annotation_text="seuil 40 %", annotation_position="top right")
            fig.update_yaxes(title="Valeurs manquantes (%)", range=[0, 100])
            fig.update_xaxes(title="", tickangle=-60)
            fig.update_layout(legend=dict(orientation="h", y=1.12, title=""))
            st.plotly_chart(chart_layout(fig, 360), use_container_width=True)
        with m2:
            grp = md.groupby("groupe")["pct"].agg(["mean", "max"]).reset_index()
            fig = px.bar(grp, x="groupe", y="mean", text=grp["mean"].map(lambda x: f"{x:.1f} %"),
                         color="groupe", color_discrete_map={"Numérique (I)": teal, "Catégorielle (C)": amber})
            fig.update_traces(textposition="outside", cliponaxis=False)
            fig.update_yaxes(title="Taux moyen (%)", range=[0, max(60, grp["mean"].max() * 1.3)])
            fig.update_xaxes(title="")
            fig.update_layout(showlegend=False)
            st.plotly_chart(chart_layout(fig, 360), use_container_width=True)
        st.caption("Lecture : les variables au-dessus du seuil de 40 % sont les plus exposées à l’imputation ; "
                   "le taux moyen compare les deux familles de variables.")

    # --- 4. Statistiques numériques
    st.markdown('<div class="section-title">4 · Statistiques des variables numériques (batch_numeric_stats)</div>',
                unsafe_allow_html=True)
    if not num_df.empty:
        n1, n2 = st.columns(2, gap="large")
        with n1:
            both = num_df.melt(id_vars="col", value_vars=["mean", "max"], var_name="stat", value_name="valeur")
            both["stat"] = both["stat"].map({"mean": "Moyenne", "max": "Maximum"})
            fig = px.bar(both, x="col", y="valeur", color="stat", barmode="group", log_y=True,
                         color_discrete_map={"Moyenne": teal, "Maximum": amber})
            fig.update_yaxes(title="Valeur (échelle log)")
            fig.update_xaxes(title="")
            fig.update_layout(legend=dict(orientation="h", y=1.12, title=""))
            st.plotly_chart(chart_layout(fig, 340), use_container_width=True)
        with n2:
            fig = px.bar(num_df.sort_values("ratio"), x="ratio", y="col", orientation="h", log_x=True,
                         color_discrete_sequence=[green])
            powers = list(range(0, int(math.ceil(math.log10(max(num_df["ratio"].max(), 10)))) + 1))
            fig.update_xaxes(title="Maximum / moyenne (échelle log)", tickvals=[10 ** i for i in powers],
                             ticktext=[number(10 ** i) for i in powers])
            fig.update_yaxes(title="")
            st.plotly_chart(chart_layout(fig, 340), use_container_width=True)
        st.caption("Lecture : un maximum très supérieur à la moyenne indique quelques valeurs extrêmes ; "
                   "la standardisation évite qu’elles dominent l’apprentissage.")

    # --- 5. CTR par C1
    st.markdown('<div class="section-title">5 · Taux de clic par valeur de C1 (batch_ctr_by_c1)</div>',
                unsafe_allow_html=True)
    if not c1_df.empty and base_ctr > 0:
        cc = c1_df.assign(c1=c1_df["c1"].astype(str).str.slice(0, 12),
                          ecart=(c1_df["ctr"] - base_ctr) * 100)
        c_left, c_right = st.columns(2, gap="large")
        with c_left:
            fig = px.scatter(cc, x="impressions", y="ctr", size="clicks", log_x=True, hover_name="c1",
                             color_discrete_sequence=[teal])
            fig.add_hline(y=base_ctr, line_dash="dash", line_color=amber,
                          annotation_text="CTR moyen", annotation_position="top left")
            fig.update_xaxes(title="Impressions (échelle log)")
            fig.update_yaxes(title="CTR", tickformat=".0%")
            st.plotly_chart(chart_layout(fig, 340), use_container_width=True)
        with c_right:
            srt = cc.sort_values("ecart")
            fig = px.bar(srt, x="ecart", y="c1", orientation="h",
                         color=srt["ecart"] >= 0, color_discrete_map={True: green, False: amber},
                         text=srt["ecart"].map(lambda x: f"{x:+.1f} pt"))
            fig.update_traces(textposition="outside", cliponaxis=False)
            lo, hi = float(srt["ecart"].min()), float(srt["ecart"].max())
            pad = max(abs(lo), abs(hi), 1) * 0.35
            fig.update_xaxes(title="Écart au CTR moyen (points)", range=[min(lo, 0) - pad, max(hi, 0) + pad])
            fig.update_yaxes(title="Valeur de C1")
            fig.update_layout(showlegend=False)
            st.plotly_chart(chart_layout(fig, 340), use_container_width=True)
        st.caption("Lecture : à gauche, chaque point est une valeur de C1 (taille = clics) ; à droite, son écart "
                   "au CTR moyen (en points de pourcentage).")

    # --- 6. CTR par tranche de I1
    st.markdown('<div class="section-title">6 · Taux de clic par tranche de I1 (batch_ctr_by_i1_range)</div>',
                unsafe_allow_html=True)
    if not i1_df.empty and base_ctr > 0:
        i_left, i_right = st.columns(2, gap="large")
        with i_left:
            lift = i1_df.assign(lift=i1_df["ctr"] / base_ctr)
            fig = px.bar(lift, x="i1_range", y="lift", text=lift["lift"].map(lambda x: f"×{x:.2f}"),
                         color_discrete_sequence=[teal])
            fig.add_hline(y=1, line_dash="dash", line_color=amber)
            fig.update_traces(textposition="outside", cliponaxis=False)
            fig.update_xaxes(title="Tranche de I1")
            fig.update_yaxes(title="CTR de la tranche / CTR moyen (tirets : 1)", range=[0, lift["lift"].max() * 1.2])
            st.plotly_chart(chart_layout(fig, 340), use_container_width=True)
        with i_right:
            share = i1_df.assign(
                Impressions=i1_df["impressions"] / i1_df["impressions"].sum() * 100,
                Clics=i1_df["clicks"] / i1_df["clicks"].sum() * 100,
            ).melt(id_vars="i1_range", value_vars=["Impressions", "Clics"], var_name="part", value_name="pct")
            fig = px.bar(share, x="i1_range", y="pct", color="part", barmode="group",
                         color_discrete_map={"Impressions": slate, "Clics": teal},
                         text=share["pct"].map(lambda x: f"{x:.0f} %"))
            fig.update_traces(textposition="outside", cliponaxis=False)
            fig.update_xaxes(title="Tranche de I1")
            fig.update_yaxes(title="Part du total (%)")
            fig.update_layout(legend=dict(orientation="h", y=1.12, title=""))
            st.plotly_chart(chart_layout(fig, 340), use_container_width=True)
        st.caption("Lecture : une tranche qui pèse plus dans les clics que dans les impressions convertit mieux "
                   "que la moyenne, une tranche qui pèse moins convertit moins bien.")

    st.markdown('<div class="section-title">Du constat à la décision de modélisation</div>', unsafe_allow_html=True)
    decisions = pd.DataFrame(
        [
            ("Environ un clic pour trois non-clics",
             "Poids de classe « balanced » ; AUC-PR, rappel, F1 et référence « jamais de clic »"),
            ("Valeurs manquantes importantes (I1, I12, C22…)",
             "Variables numériques imputées par la médiane de l’entraînement ; valeurs C manquantes ignorées par le hachage"),
            ("Variables catégorielles anonymisées C1–C26",
             "FeatureHasher : vecteur de taille fixe, valeurs jamais vues acceptées"),
            ("Variables numériques très asymétriques",
             "Standardisation ajustée sur l’entraînement uniquement"),
            ("L’ordre d’arrivée simule le temps",
             "Découpage chronologique 60 / 20 / 20 par event_id, sans fuite du futur"),
        ],
        columns=["Constat de l’analyse", "Décision dans le pipeline Spark ML"],
    )
    st.markdown(
        "| " + " | ".join(decisions.columns) + " |\n|---|---|\n"
        + "\n".join(f"| {a} | {b} |" for a, b in decisions.itertuples(index=False))
    )
    st.caption("Piste d’amélioration : l’imputation par la médiane efface le signal « valeur absente ». "
               "Ajouter un indicateur de valeur manquante (par exemple pour I1) pourrait être testé. "
               "Les performances obtenues avec ces choix sont dans l’onglet « Modèles ».")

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

with models_tab:
    st.markdown('<div class="section-title">Résultats de la modélisation</div>', unsafe_allow_html=True)
    try:
        final = query_df(
            'SELECT model, params, version, train_rows, val_rows, test_rows, hash_features, auc_pr, auc_roc, '
            '"precision" AS prec, recall, f1, accuracy, tp, fp, fn, tn FROM model_final'
        )
        comp = query_df(
            'SELECT technique, seconds, auc_pr, auc_roc, "precision" AS prec, recall, f1, accuracy '
            "FROM model_comparison ORDER BY auc_pr DESC"
        )
    except (psycopg2.Error, pd.errors.DatabaseError):
        final, comp = pd.DataFrame(), pd.DataFrame()
        st.info("Résultats des modèles absents de PostgreSQL. Lancez batch/publish_model_results.py "
                "(ou batch/train_model.py) puis actualisez la page.")

    is_base = final["model"].astype(str).str.startswith("baseline") if not final.empty else None
    if not final.empty and is_base.any() and (~is_base).any():
        m = final[~is_base].iloc[0]
        b = final[is_base].iloc[0]
        tp_, fp_, fn_, tn_ = (int(m[k]) for k in ("tp", "fp", "fn", "tn"))

        st.caption(
            f"Modèle retenu : **{m['model']}** · paramètres {m['params']} · version {m['version']} · "
            f"découpage chronologique par event_id : entraînement {number(m['train_rows'])} / "
            f"validation {number(m['val_rows'])} / test {number(m['test_rows'])} · "
            f"variables C* hachées sur {number(m['hash_features'])} dimensions"
        )

        st.markdown('<div class="section-title">Résultat final sur le jeu de test (évalué une seule fois)</div>',
                    unsafe_allow_html=True)
        k1, k2, k3, k4 = st.columns(4)
        k1.metric("AUC-PR", f"{m['auc_pr']:.4f}", f"{m['auc_pr'] - b['auc_pr']:+.4f} vs référence")
        k2.metric("AUC-ROC", f"{m['auc_roc']:.4f}", f"{m['auc_roc'] - b['auc_roc']:+.4f} vs référence")
        k3.metric("Rappel", f"{m['recall']:.2%}", help="Part des vrais clics retrouvés par le modèle (seuil 0,5).")
        k4.metric("F1", f"{m['f1']:.4f}", help="Moyenne harmonique de la précision et du rappel.")
        k5, k6, k7, k8 = st.columns(4)
        k5.metric("Précision", f"{m['prec']:.2%}", help="Part des clics prédits qui sont de vrais clics.")
        k6.metric("Exactitude", f"{m['accuracy']:.2%}",
                  f"{m['accuracy'] - b['accuracy']:+.2%} vs référence", delta_color="off")
        k7.metric("Taux de clic du test", f"{b['auc_pr']:.2%}",
                  help="AUC-PR d'un tirage au hasard = proportion de clics dans le jeu de test.")
        k8.metric("Gain sur le hasard", f"× {m['auc_pr'] / b['auc_pr']:.2f}" if b["auc_pr"] else "—",
                  help="AUC-PR du modèle divisée par le taux de clic du test.")

        left, right = st.columns([1.1, 1], gap="large")
        with left:
            st.markdown('<div class="section-title">Matrice de confusion (test)</div>', unsafe_allow_html=True)
            heat = go.Figure(data=go.Heatmap(
                z=[[tn_, fp_], [fn_, tp_]],
                x=["Prédit : non-clic", "Prédit : clic"],
                y=["Réel : non-clic", "Réel : clic"],
                text=[[f"TN {tn_:,}".replace(",", " "), f"FP {fp_:,}".replace(",", " ")],
                      [f"FN {fn_:,}".replace(",", " "), f"TP {tp_:,}".replace(",", " ")]],
                texttemplate="%{text}", colorscale=[[0, "#dceeea"], [1, "#176b87"]], showscale=False,
            ))
            heat.update_yaxes(autorange="reversed")
            st.plotly_chart(chart_layout(heat, 320), use_container_width=True)
        with right:
            st.markdown('<div class="section-title">Modèle et référence « jamais de clic »</div>',
                        unsafe_allow_html=True)
            versus = pd.DataFrame({
                "Métrique": ["AUC-PR", "AUC-ROC", "Précision", "Rappel", "F1", "Exactitude"],
                "Modèle": [m["auc_pr"], m["auc_roc"], m["prec"], m["recall"], m["f1"], m["accuracy"]],
                "Référence": [b["auc_pr"], b["auc_roc"], b["prec"], b["recall"], b["f1"], b["accuracy"]],
            })
            st.dataframe(versus.round(4), hide_index=True, use_container_width=True)

        st.info(
            f"**Lecture.** Sur {number(m['test_rows'])} impressions de test, le modèle retrouve "
            f"{tp_ / max(tp_ + fn_, 1):.0%} des clics (rappel), mais {fp_ / max(tp_ + fp_, 1):.0%} de ses "
            f"clics prédits sont de faux positifs ({number(fp_)} FP pour {number(tp_)} TP). La référence « jamais de "
            f"clic » a une exactitude plus élevée ({b['accuracy']:.1%} contre {m['accuracy']:.1%}) mais un rappel "
            f"nul : avec des classes déséquilibrées, l'AUC-PR, le rappel et le F1 sont plus informatifs que "
            f"l'exactitude. Les classes sont pondérées à l'entraînement et le seuil de décision est 0,5."
        )

    if not comp.empty:
        st.markdown('<div class="section-title">Comparaison des trois techniques (jeu de validation)</div>',
                    unsafe_allow_html=True)
        labels = {"auc_pr": "AUC-PR", "auc_roc": "AUC-ROC", "prec": "Précision", "recall": "Rappel", "f1": "F1"}
        long = comp.melt(id_vars="technique", value_vars=list(labels), var_name="metrique", value_name="valeur")
        long["metrique"] = long["metrique"].map(labels)
        fig = px.bar(long, x="metrique", y="valeur", color="technique", barmode="group",
                     color_discrete_sequence=["#176b87", "#21a88b", "#f2b45b"],
                     text=long["valeur"].map(lambda x: f"{x:.2f}"))
        fig.update_traces(textposition="outside", cliponaxis=False)
        fig.update_yaxes(range=[0, 1], title="Valeur")
        fig.update_xaxes(title="")
        st.plotly_chart(chart_layout(fig, 360), use_container_width=True)
        table = comp.rename(columns={"technique": "Technique", "seconds": "Durée (s)", "auc_pr": "AUC-PR",
                                     "auc_roc": "AUC-ROC", "prec": "Précision", "recall": "Rappel",
                                     "f1": "F1", "accuracy": "Exactitude"})
        table["Durée (s)"] = table["Durée (s)"].round(0).astype(int)
        st.dataframe(table.round(4), hide_index=True, use_container_width=True)
        st.caption(f"Technique retenue : **{comp.iloc[0]['technique']}** (meilleure AUC-PR sur la validation).")

    try:
        tuning = query_df("SELECT params, auc_pr_validation FROM model_tuning ORDER BY auc_pr_validation")
    except (psycopg2.Error, pd.errors.DatabaseError):
        tuning = pd.DataFrame()
    if not tuning.empty:
        st.markdown('<div class="section-title">Réglage des hyperparamètres (AUC-PR sur la validation)</div>',
                    unsafe_allow_html=True)
        tuning["retenu"] = tuning["auc_pr_validation"] == tuning["auc_pr_validation"].max()
        fig = px.bar(tuning, x="auc_pr_validation", y="params", orientation="h", color="retenu",
                     color_discrete_map={True: "#21a88b", False: "#9ed9cf"},
                     text=tuning["auc_pr_validation"].map(lambda x: f"{x:.4f}"))
        fig.update_traces(textposition="outside", cliponaxis=False)
        fig.update_xaxes(title="AUC-PR (validation)", range=[0, tuning["auc_pr_validation"].max() * 1.15])
        fig.update_yaxes(title="Combinaison testée")
        fig.update_layout(showlegend=False)
        st.plotly_chart(chart_layout(fig, 300), use_container_width=True)
        edge = tuning.loc[tuning["retenu"], "params"].iloc[0]
        st.caption(f"Combinaison retenue : {edge}. Si elle se situe au bord de la grille, une grille plus large "
                   "pourrait encore améliorer le score.")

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
                heat.update_yaxes(autorange="reversed")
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
