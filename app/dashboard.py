"""Dashboard Streamlit — offres LinkedIn juniors à temps plein (couche Gold, HDFS + Delta Lake).

Le dashboard ne lit QUE des tables pré-calculées de /lakehouse/gold/ (consigne J4).
"""
from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from pyspark.sql import SparkSession

st.set_page_config(
    page_title="Offres juniors · LinkedIn Lakehouse",
    page_icon=":material/map:",
    layout="wide",
    initial_sidebar_state="collapsed",
)

GOLD = "/lakehouse/gold"
GOLD_MAP = f"{GOLD}/junior_ft_state_industry"
GOLD_PARETO = f"{GOLD}/junior_ft_industry_pareto"
GOLD_TREND = f"{GOLD}/junior_ft_weekly_trend"
GOLD_QUALITY = f"{GOLD}/junior_ft_state_quality"
GOLD_SEGMENTS = f"{GOLD}/state_junior_segments"
GOLD_TABLES = [GOLD_MAP, GOLD_PARETO, GOLD_TREND, GOLD_QUALITY, GOLD_SEGMENTS]
ALL_SECTORS = "Tous secteurs"
ALL_SEGMENTS = "Tous les segments (51 zones)"
N_ZONES = 51  # 50 États + District of Columbia
US_MEDIAN_SALARY_REF = 55110.0

# ==============================================================================
# Thème : palette de référence (validée CVD), déclinée en clair et en sombre
# ==============================================================================
THEMES = {
    "light": dict(
        surface="#ffffff", plane="#f9f9f9", ink="#0f172a", ink2="#475569", grid="#e2e8f0",
        axis="#cbd5e1", border="rgba(15,23,42,0.09)", accent="#257de0", muted="#cbd5e1",
        land="#f1f5f9", aqua="#00b894", surface_alt="#f8fafc",
        seq=["#dbeafe", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"],
        ordinal=["#338ced", "#00b894", "#6a4ce2", "#f47230"],
    ),
    "dark": dict(
        surface="#161b26", plane="#0b0f17", ink="#f1f5f9", ink2="#94a3b8", grid="#263042",
        axis="#334155", border="rgba(255,255,255,0.10)", accent="#38bdf8", muted="#334155",
        land="#1e293b", aqua="#00a888", surface_alt="#1e2536",
        seq=["#0e3d7e", "#0f4a96", "#1757ac", "#2370cd", "#338ced", "#6aabf1", "#bae6fd"],
        ordinal=["#38bdf8", "#00b894", "#a78bfa", "#fb923c"],
    ),
}
try:
    MODE = "dark" if st.context.theme.type == "dark" else "light"
except Exception:  # contexte sans navigateur (tests)
    MODE = "light"
T = THEMES[MODE]
FONT = "Inter, 'Segoe UI', system-ui, -apple-system, sans-serif"
# Teintes décoratives (créneaux catégoriels de la palette) : identité visuelle des cartes
TONES = {
    "light": {"blue": "#257de0", "aqua": "#00b894", "orange": "#f47230", "violet": "#6a4ce2", "teal": "#0d9488"},
    "dark": {"blue": "#38bdf8", "aqua": "#00a888", "orange": "#fb923c", "violet": "#a78bfa", "teal": "#2dd4bf"},
}[MODE]
if MODE == "light":
    HERO_BG = "linear-gradient(125deg, #0b2e63 0%, #1552a3 45%, #257de0 78%, #00b894 132%)"
    APP_BG = ("radial-gradient(1200px 520px at 88% -10%, rgba(0,184,148,.11), transparent 60%),"
              "radial-gradient(1000px 520px at -10% 0%, rgba(37,125,224,.13), transparent 55%), #f4f7fb")
    CARD_SHADOW = "0 1px 3px rgba(15,23,42,.05), 0 10px 28px -6px rgba(14,61,126,.08)"
    CARD_HOVER_SHADOW = "0 4px 12px rgba(15,23,42,.08), 0 16px 32px -6px rgba(14,61,126,.14)"
else:
    HERO_BG = "linear-gradient(125deg, #091e42 0%, #13468c 48%, #1e64b8 78%, #00a888 135%)"
    APP_BG = ("radial-gradient(1200px 520px at 88% -10%, rgba(0,168,136,.14), transparent 60%),"
              "radial-gradient(1000px 520px at -10% 0%, rgba(56,189,248,.15), transparent 55%), #0b0f17")
    CARD_SHADOW = "0 2px 4px rgba(0,0,0,.45), 0 10px 28px -4px rgba(0,0,0,.4)"
    CARD_HOVER_SHADOW = "0 6px 16px rgba(0,0,0,.55), 0 18px 36px -4px rgba(0,0,0,.5)"


def rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    return f"rgba({int(h[0:2], 16)},{int(h[2:4], 16)},{int(h[4:6], 16)},{alpha})"


TONE_CSS = "\n".join(
    f".kpi.t-{name} {{ border-top: 4px solid {c}; background: linear-gradient(180deg, {rgba(c, .11)} 0%, {T['surface']} 68%); }}\n"
    f".kpi.t-{name} .lbl {{ color: {c}; }}\n"
    f".kpi.t-{name} .dot {{ background: {c}; box-shadow: 0 0 0 4px {rgba(c, .18)}; }}\n"
    f".kpi.t-{name} .badge {{ background: {rgba(c, .13)}; color: {c}; border: 1px solid {rgba(c, .25)}; }}"
    for name, c in TONES.items()
)

st.html(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800&display=swap');
.stApp, .stMarkdown, .stCaption, h1, h2, h3, h4, label, button, input {{ font-family: {FONT}; }}
.block-container {{ max-width: 1400px; padding-top: 3.6rem; padding-bottom: 3rem; }}
h1 {{ font-size: 1.95rem !important; font-weight: 800 !important; letter-spacing: -0.02em; margin-bottom: .15rem !important; }}
h2 {{ font-size: 1.32rem !important; font-weight: 700 !important; margin-top: 1.7rem !important; letter-spacing: -0.01em; }}
h3 {{ font-size: 1.04rem !important; font-weight: 650 !important; color: {T['ink']}; }}
.scope {{ color: {T['ink2']}; font-size: .93rem; margin: 0 0 .85rem 0; line-height: 1.55; }}
.scope b {{ color: {T['ink']}; font-weight: 600; }}

/* ---- Fond de page : léger halo bleu / aqua ---- */
.stApp {{ background: {APP_BG}; background-attachment: fixed; }}
[data-testid="stHeader"] {{ background: transparent; }}

/* ---- Bandeau d'en-tête Hero ---- */
.hero {{ background: {HERO_BG}; border-radius: 22px; padding: 28px 32px 24px; margin: 0 0 18px 0;
         box-shadow: 0 14px 36px -6px rgba(11,46,99,.32); position: relative; overflow: hidden;
         border: 1px solid rgba(255,255,255,.14); }}
.hero::after {{ content: ""; position: absolute; right: -50px; top: -75px; width: 290px; height: 290px; border-radius: 50%;
                background: radial-gradient(circle, rgba(255,255,255,.18), transparent 70%); pointer-events: none; }}
.hero::before {{ content: ""; position: absolute; left: 38%; bottom: -110px; width: 340px; height: 220px; border-radius: 50%;
                 background: radial-gradient(circle, rgba(0,184,148,.22), transparent 70%); pointer-events: none; }}
.hero-top {{ display: flex; flex-wrap: wrap; align-items: center; justify-content: space-between; gap: 10px; margin-bottom: 10px; }}
.hero .eyebrow {{ display: inline-flex; align-items: center; gap: 6px; color: #ffffff; background: rgba(255,255,255,.16);
                  border: 1px solid rgba(255,255,255,.28); font-size: .74rem; font-weight: 700; letter-spacing: .06em;
                  text-transform: uppercase; padding: 4px 12px; border-radius: 999px; backdrop-filter: blur(6px); }}
.hero-chips {{ display: flex; flex-wrap: wrap; gap: 8px; margin-top: 12px; position: relative; z-index: 1; }}
.hero-chip {{ display: inline-flex; align-items: center; gap: 6px; font-size: .78rem; font-weight: 500;
              color: rgba(255,255,255,.93); background: rgba(15,23,42,.26); border: 1px solid rgba(255,255,255,.20);
              padding: 4px 11px; border-radius: 999px; backdrop-filter: blur(4px); }}
.hero-chip b {{ color: #ffffff; font-weight: 700; }}
.hero h1 {{ color: #ffffff !important; margin: 0 0 6px 0 !important; padding: 0 !important; }}
.hero .scope {{ color: rgba(255,255,255,.88); margin: 0; max-width: 960px; }}
.hero .scope b {{ color: #ffffff; }}

/* ---- Titres de section avec barre dégradée ---- */
h2 {{ display: flex; align-items: center; gap: 10px; }}
h2::before {{ content: ""; width: 6px; height: 1.25em; border-radius: 4px;
              background: linear-gradient(180deg, {TONES['blue']}, {TONES['aqua']}); flex: none; }}

/* ---- Cartes KPI colorées ---- */
.kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(205px, 1fr)); gap: 15px; margin: .5rem 0 1.05rem 0; }}
.kpi {{ background: {T['surface']}; border: 1px solid {T['border']}; border-radius: 18px; padding: 16px 18px 15px; min-width: 0;
        box-shadow: {CARD_SHADOW}; transition: transform .18s ease, box-shadow .18s ease; position: relative; overflow: hidden; }}
.kpi:hover {{ transform: translateY(-3px); box-shadow: {CARD_HOVER_SHADOW}; }}
.kpi-head {{ display: flex; align-items: center; justify-content: space-between; gap: 8px; }}
.kpi .lbl {{ color: {T['ink2']}; font-size: .76rem; font-weight: 700; text-transform: uppercase; letter-spacing: .06em;
             display: flex; align-items: center; gap: 8px; }}
.kpi .dot {{ width: 8px; height: 8px; border-radius: 50%; background: {T['accent']}; flex: none; }}
.kpi .badge {{ font-size: .71rem; font-weight: 700; padding: 2px 8px; border-radius: 999px; white-space: nowrap; }}
.kpi .val {{ color: {T['ink']}; font-size: 2.05rem; font-weight: 800; line-height: 1.15; margin-top: 9px;
             font-variant-numeric: tabular-nums; white-space: nowrap; letter-spacing: -0.02em; }}
.kpi .sub {{ color: {T['ink2']}; font-size: .83rem; margin-top: 4px; line-height: 1.35; }}
{TONE_CSS}

/* ---- Bandeau Podium Top 3 États ---- */
.podium-strip {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(240px, 1fr)); gap: 12px;
                 margin: 0 0 1.25rem 0; }}
.podium-item {{ display: flex; align-items: center; gap: 12px; background: {T['surface']};
                border: 1px solid {T['border']}; border-radius: 14px; padding: 10px 14px;
                box-shadow: {CARD_SHADOW}; }}
.podium-rank {{ width: 32px; height: 32px; border-radius: 10px; display: flex; align-items: center; justify-content: center;
                font-weight: 800; font-size: .84rem; color: #ffffff;
                background: linear-gradient(135deg, {TONES['blue']}, {TONES['aqua']}); flex: none; }}
.podium-body {{ min-width: 0; flex: 1; }}
.podium-title {{ font-weight: 700; font-size: .92rem; color: {T['ink']}; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }}
.podium-meta {{ font-size: .80rem; color: {T['ink2']}; margin-top: 1px; font-variant-numeric: tabular-nums; }}

/* ---- Graphiques & Conteneurs posés sur des cartes ---- */
[class*="st-key-card"] {{ background: {T['surface']}; border-radius: 18px !important; box-shadow: {CARD_SHADOW};
                          border: 1px solid {T['border']} !important; padding: 16px 18px 10px; }}
.note {{ color: {T['ink2']}; font-size: .85rem; background: {rgba(TONES['blue'], .07)}; border-left: 3.5px solid {TONES['blue']};
         border-radius: 0 12px 12px 0; padding: 10px 14px; margin: .35rem 0 .85rem 0; line-height: 1.5; }}
.note b {{ color: {T['ink']}; }}
[data-testid="stDataFrame"] {{ border-radius: 12px; overflow: hidden; }}

/* ---- Cartes Tests Statistiques & Architecture (Page Méthodologie) ---- */
.stat-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); gap: 14px; margin: .8rem 0 1.4rem 0; }}
.stat-card {{ background: {T['surface']}; border: 1px solid {T['border']}; border-radius: 16px; padding: 16px 18px;
              box-shadow: {CARD_SHADOW}; display: flex; flex-direction: column; justify-content: space-between; gap: 8px; }}
.stat-card .stat-top {{ display: flex; align-items: center; justify-content: space-between; gap: 8px; }}
.stat-card .stat-name {{ font-size: .82rem; font-weight: 700; text-transform: uppercase; letter-spacing: .05em; color: {TONES['blue']}; }}
.stat-card .verdict {{ font-size: .73rem; font-weight: 700; padding: 2px 9px; border-radius: 999px; }}
.verdict.ok {{ background: {rgba(TONES['aqua'], .15)}; color: {TONES['aqua']}; border: 1px solid {rgba(TONES['aqua'], .3)}; }}
.verdict.neutral {{ background: {rgba(TONES['orange'], .14)}; color: {TONES['orange']}; border: 1px solid {rgba(TONES['orange'], .3)}; }}
.stat-card .stat-q {{ font-size: .95rem; font-weight: 700; color: {T['ink']}; line-height: 1.35; }}
.stat-card .stat-metrics {{ font-size: .82rem; font-weight: 600; color: {T['ink2']}; font-variant-numeric: tabular-nums;
                            background: {T['surface_alt']}; padding: 6px 10px; border-radius: 8px; }}
.stat-card .stat-takeaway {{ font-size: .84rem; color: {T['ink2']}; line-height: 1.45; }}

.arch-flow {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 14px; margin: .8rem 0 1.4rem 0; }}
.arch-step {{ background: {T['surface']}; border: 1px solid {T['border']}; border-radius: 16px; padding: 15px 17px;
              box-shadow: {CARD_SHADOW}; border-left: 4px solid {TONES['blue']}; }}
.arch-step .step-tag {{ font-size: .74rem; font-weight: 800; text-transform: uppercase; letter-spacing: .06em; color: {TONES['blue']}; }}
.arch-step .step-title {{ font-size: 1.0rem; font-weight: 700; color: {T['ink']}; margin: 4px 0 6px 0; }}
.arch-step .step-desc {{ font-size: .84rem; color: {T['ink2']}; line-height: 1.45; margin: 0; }}

/* ---- Onglets en pilules + accent de la palette (au lieu du rouge Streamlit) ---- */
[data-testid="stTab"] {{ border-radius: 999px; padding: 5px 15px !important; margin-right: 6px; transition: background .15s ease; }}
[data-testid="stTab"]:hover {{ background: {rgba(TONES['blue'], .08)}; }}
[data-testid="stTab"][aria-selected="true"] {{ background: {rgba(TONES['blue'], .14)}; }}
[data-testid="stTab"][aria-selected="true"], [data-testid="stTab"][aria-selected="true"] * {{ color: {T['accent']} !important; }}
[data-testid="stTab"] > div:last-child:empty {{ display: none; }}
[data-testid="stTab"] p {{ font-size: .94rem; font-weight: 600; }}
[data-testid="stSelectbox"]:focus-within div {{ border-color: {T['accent']} !important; }}
[data-testid="stTopNavLink"][aria-current="page"], [data-testid="stTopNavLink"][aria-current="page"] * {{ color: {T['accent']} !important; }}

@media (max-width: 640px) {{
  .block-container {{ padding-left: 1rem; padding-right: 1rem; }}
  .hero {{ padding: 20px 18px 16px; border-radius: 16px; }}
  h1 {{ font-size: 1.45rem !important; }}
  .kpi .val {{ font-size: 1.6rem; }}
}}
</style>
""")


# ==============================================================================
# Données Gold
# ==============================================================================
@st.cache_resource
def get_spark():
    return (
        SparkSession.builder
        .appName("StreamlitGoldReader")
        .config("spark.driver.memory", "512m")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


@st.cache_data(ttl=60, show_spinner="Lecture de la couche Gold sur HDFS…")
def load_gold_table(hdfs_path: str) -> pd.DataFrame:
    return get_spark().read.format("delta").load(hdfs_path).toPandas()


@st.cache_data(ttl=300, show_spinner=False)
def delta_details() -> pd.DataFrame:
    spark, rows = get_spark(), []
    for path in GOLD_TABLES:
        d = spark.sql(f"DESCRIBE DETAIL delta.`{path}`").collect()[0]
        v = spark.sql(f"DESCRIBE HISTORY delta.`{path}`").agg({"version": "max"}).collect()[0][0]
        rows.append({
            "Table Gold": path.rsplit("/", 1)[-1], "Version Delta": int(v), "Fichiers Parquet": int(d["numFiles"]),
            "Taille (Ko)": round(d["sizeInBytes"] / 1024, 1), "Dernière écriture": d["lastModified"],
        })
    return pd.DataFrame(rows)


def fmt(n) -> str:
    return f"{int(round(n)):,}".replace(",", " ")


def pct(x, digits=1) -> str:
    return f"{x:.{digits}f}".replace(".", ",") + " %"


def money(x) -> str:
    return "—" if pd.isna(x) else f"{fmt(x)} $"


def style(fig: go.Figure, height: int, **layout) -> go.Figure:
    base = dict(
        height=height, font=dict(family=FONT, size=13, color=T["ink"]), separators=", ",
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=8, r=16, t=8, b=8), showlegend=False,
        hoverlabel=dict(bgcolor=T["surface"], bordercolor=T["axis"], font=dict(family=FONT, size=13, color=T["ink"])),
    )
    fig.update_layout(**{**base, **layout})
    fig.update_xaxes(automargin=True, gridcolor=T["grid"], linecolor=T["axis"], zerolinecolor=T["axis"],
                     tickfont=dict(color=T["ink2"]), title_font=dict(color=T["ink2"], size=12))
    fig.update_yaxes(automargin=True, gridcolor=T["grid"], linecolor=T["axis"], zerolinecolor=T["axis"],
                     tickfont=dict(color=T["ink"]), title_font=dict(color=T["ink2"], size=12))
    return fig


def show(fig: go.Figure, key: str):
    st.plotly_chart(fig, width="stretch", theme=None, key=key,
                    config={"displayModeBar": False, "responsive": True, "locale": "fr"})


def hbar(labels, values, texts, hovers, colors, height):
    fig = go.Figure(go.Bar(
        x=values, y=labels, orientation="h", marker=dict(color=colors, cornerradius=5),
        text=texts, textposition="auto", insidetextanchor="end", cliponaxis=False, constraintext="none",
        insidetextfont=dict(size=12, color=["#ffffff" if c in (T["accent"], TONES["aqua"]) else T["ink"]
                                            for c in (colors if isinstance(colors, list) else [colors] * len(values))]),
        outsidetextfont=dict(color=T["ink"], size=12),
        hovertext=hovers, hoverinfo="text",
    ))
    style(fig, height, bargap=0.26)
    fig.update_xaxes(showgrid=False, showticklabels=False, range=[0, max(values) * 1.34 if len(values) else 1])
    fig.update_yaxes(autorange="reversed", showgrid=False, ticks="", ticklabelstandoff=6)
    return fig


def load_or_stop():
    try:
        return load_gold_table(GOLD_MAP), load_gold_table(GOLD_PARETO)
    except Exception as exc:
        st.error(f"Tables Gold introuvables ({exc.__class__.__name__}). Exécutez les notebooks J1 à J3 puis rechargez.")
        st.stop()


# ==============================================================================
# Requêtes Gold (J3/J4) et justifications, affichées sous chaque visualisation
# ==============================================================================
SQL_MAP = """WITH by_sector AS (               -- granularité offre × secteur (Silver)
  SELECT COALESCE(state_code, 'NA') AS state_code, industry_name,
         COUNT(DISTINCT job_id)                    AS nb_offres,
         PERCENTILE_APPROX(annual_salary_usd, 0.5) AS salaire_median_usd
  FROM v_silver WHERE is_junior_full_time
  GROUP BY 1, 2),
all_sectors AS (                       -- 'Tous secteurs' : une ligne par offre distincte
  SELECT COALESCE(state_code, 'NA'), 'Tous secteurs', COUNT(*),
         PERCENTILE_APPROX(annual_salary_usd, 0.5)
  FROM v_junior_jobs GROUP BY 1)
SELECT *, ROW_NUMBER() OVER (PARTITION BY state_code
                             ORDER BY nb_offres DESC, industry_name) AS rang_secteur_dans_etat
FROM by_sector
UNION ALL SELECT *, NULL FROM all_sectors
-- → /lakehouse/gold/junior_ft_state_industry"""

SQL_TOP_STATES = """SELECT state_name, nb_offres,
       ROUND(nb_offres * 100.0 / SUM(nb_offres) OVER (), 1) AS part_pct
FROM junior_ft_state_industry          -- table Gold
WHERE industry_name = :secteur_choisi AND state_code <> 'NA'
ORDER BY nb_offres DESC
LIMIT 12"""

SQL_PARETO = """SELECT DENSE_RANK() OVER (ORDER BY nb_offres DESC) AS rang, industry_name, nb_offres,
       ROUND(nb_offres * 100.0 / n_offres_juniors_distinctes, 2) AS part_offres_juniors_pct,
       SUM(nb_offres) OVER (ORDER BY nb_offres DESC
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
         * 100.0 / SUM(nb_offres) OVER () AS pareto_cumul_pct
FROM (SELECT industry_name, COUNT(DISTINCT job_id) AS nb_offres
      FROM v_silver WHERE is_junior_full_time GROUP BY industry_name)
-- → /lakehouse/gold/junior_ft_industry_pareto"""

SQL_DOMINANT = """SELECT d.state_name, d.industry_name AS secteur_dominant, d.nb_offres,
       ROUND(d.nb_offres * 100.0 / t.nb_offres) AS part_pct, t.nb_offres AS total_etat
FROM junior_ft_state_industry d        -- table Gold
JOIN junior_ft_state_industry t
  ON t.state_code = d.state_code AND t.industry_name = 'Tous secteurs'
WHERE d.rang_secteur_dans_etat = 1 AND d.state_code <> 'NA'
ORDER BY total_etat DESC"""

SQL_TREND = """WITH ft_jobs AS (                  -- une ligne par offre temps plein distincte
  SELECT job_id, MAX(listed_date) AS listed_date, MAX(CAST(is_entry_level AS INT)) AS is_entry
  FROM v_silver WHERE is_full_time GROUP BY job_id),
weekly AS (
  SELECT DATE(DATE_TRUNC('WEEK', listed_date)) AS semaine,
         SUM(is_entry) AS nb_offres_juniors_ft, COUNT(*) AS nb_offres_ft
  FROM ft_jobs WHERE listed_date IS NOT NULL GROUP BY 1)
SELECT semaine, nb_offres_juniors_ft,
       ROUND(nb_offres_juniors_ft * 100.0 / nb_offres_ft, 2) AS part_juniors_pct,
       LAG(nb_offres_juniors_ft, 1) OVER (ORDER BY semaine) AS semaine_precedente,
       ROUND(AVG(nb_offres_juniors_ft) OVER (ORDER BY semaine
             ROWS BETWEEN 2 PRECEDING AND CURRENT ROW), 1)   AS moyenne_glissante_3s
FROM weekly
-- → /lakehouse/gold/junior_ft_weekly_trend"""

SQL_QUALITY = """SELECT state_source,   -- location_code | location_name | fips | non_identifie
       state_check,    -- localisation vs FIPS : concordant | discordant | non_comparable
       COUNT(*) AS nb_offres
FROM v_junior_jobs     -- une ligne par offre distincte
GROUP BY state_source, state_check
-- → /lakehouse/gold/junior_ft_state_quality"""

SQL_SEGMENTS = """-- Agrégation PySpark par État (offres temps plein distinctes, État identifié), J4 §2
SELECT state_code,
       SUM(CAST(is_entry_level AS INT))                                AS nb_offres_juniors_ft,
       ROUND(SUM(CAST(is_entry_level AS INT)) * 100.0 / COUNT(*), 2)   AS part_juniors_ft_pct,
       PERCENTILE_APPROX(IF(is_entry_level, annual_salary_usd, NULL), 0.5) AS salaire_median_junior_usd,
       AVG(IF(is_entry_level, CAST(is_remote AS DOUBLE), NULL))        AS part_remote_juniors
FROM full_time_jobs GROUP BY state_code
-- + nb_secteurs_juniors (COUNT DISTINCT industry_name), puis en Python :
-- log1p(volumes) → StandardScaler → KMeans(k=4, n_init=20, random_state=42)
-- → /lakehouse/gold/state_junior_segments"""

WHY = {
    "map": "**Comptage en offres distinctes** (`COUNT(DISTINCT job_id)`) : une offre liée à 3 secteurs est comptée une fois "
           "par secteur, mais **une seule fois** dans « Tous secteurs », calculé à part. Les offres sans État identifiable "
           "restent dans `NA` (KPI « Sans État identifié ») au lieu d'être réparties arbitrairement. Le salaire est résumé "
           "par la **médiane** (`PERCENTILE_APPROX`) car sa distribution est asymétrique (skewness = 2,54).",
    "states": "Les volumes par État sont très asymétriques (skewness = 2,07 ; moyenne 546 contre médiane 344) : un classement "
              "et une **part en %** des offres localisées se lisent mieux qu'une moyenne.",
    "pareto": "`DENSE_RANK` classe les secteurs et la **somme cumulée** (fenêtre `ROWS UNBOUNDED PRECEDING`) donne la courbe de "
              "Pareto : la répartition par secteur est extrêmement concentrée (skewness = 8,89 ; moyenne 124 contre médiane 11). "
              "Les parts sont calculées sur les offres juniors **distinctes**, d'où une somme supérieure à 100 %.",
    "dominant": "`ROW_NUMBER() OVER (PARTITION BY state_code ORDER BY nb_offres DESC)` désigne un seul secteur dominant par État "
                "(égalités départagées par ordre alphabétique). La part est rapportée au total de l'État, tous secteurs.",
    "trend": "`LAG` compare chaque semaine à la précédente et la moyenne glissante sur 3 semaines lisse le bruit. "
             "On suit aussi la **part** de juniors parmi le temps plein : elle reste stable, ce qui montre que le pic final "
             "vient de la date de collecte du dataset, pas d'un changement du marché.",
    "quality": "Chaque offre garde la méthode qui a servi à trouver son État (`state_source`). Quand la localisation et le code "
               "FIPS sont tous deux présents, on vérifie qu'ils désignent le même État : **100 % de concordance**, ce qui "
               "valide la règle de rattachement.",
    "segments": "Les volumes et le salaire sont asymétriques : `log1p` réduit l'effet des valeurs extrêmes, puis `StandardScaler` "
                "met les 5 variables à la même échelle pour que le volume n'écrase pas la distance euclidienne du K-Means. "
                "k = 4, segments nommés d'après les **médianes** de chaque cluster.",
}


def sql_box(sql: str, why_key: str):
    """Requête Spark SQL de la table Gold et justification statistique, repliées sous la visualisation."""
    with st.expander("Requête SQL & Justification statistique", icon=":material/code:"):
        st.code(sql, language="sql")
        st.markdown(WHY[why_key])


# ==============================================================================
# Page 1 — Vue d'ensemble
# ==============================================================================
def page_overview():
    df_map, df_pareto = load_or_stop()
    try:
        df_trend = load_gold_table(GOLD_TREND).sort_values("semaine")
    except Exception:
        df_trend = None
    try:
        df_seg = load_gold_table(GOLD_SEGMENTS)
    except Exception:
        df_seg = None

    scope = "Offres LinkedIn <b>Entry level</b> · <b>Full-time</b> aux États-Unis · comptage en offres distinctes"
    period_chip = "Dataset Kaggle · <b>123 849 offres</b>"
    if df_trend is not None and len(df_trend):
        start = pd.to_datetime(df_trend["semaine"].min())
        end = pd.to_datetime(df_trend["semaine"].max()) + timedelta(days=6)
        recent = df_trend[pd.to_datetime(df_trend["semaine"]) >= end - timedelta(days=27)]["nb_offres_juniors_ft"].sum()
        share_recent = recent / max(df_trend["nb_offres_juniors_ft"].sum(), 1) * 100
        scope += (f" · publiées du <b>{start:%d/%m/%Y}</b> au <b>{end:%d/%m/%Y}</b>"
                  f" ({pct(share_recent, 0)} sur les 4 dernières semaines)")
        period_chip = f"Période : <b>{start:%d/%m/%Y} → {end:%d/%m/%Y}</b>"

    st.html(
        '<div class="hero">'
        '<div class="hero-top">'
        '<span class="eyebrow">Data Lakehouse · HDFS 3.5 + Spark 4.2 + Delta Lake 4.4</span>'
        '<span class="eyebrow">Architecture Médaillon · Couche Gold</span>'
        '</div>'
        f'<h1>Où trouver un premier emploi à temps plein aux États-Unis ?</h1>'
        f'<p class="scope">{scope}</p>'
        '<div class="hero-chips">'
        f'<span class="hero-chip">{period_chip}</span>'
        '<span class="hero-chip">Périmètre : <b>29 399 offres juniors FT</b></span>'
        '<span class="hero-chip">Couverture : <b>50 États + Washington, D.C.</b></span>'
        '<span class="hero-chip">Nomenclature : <b>286 secteurs LinkedIn</b></span>'
        '</div>'
        '</div>'
    )

    # ---- Barre de contrôle interactive (Secteur + Segment K-Means + Métrique + Export CSV) ----
    sector_counts = df_pareto.set_index("industry_name")["nb_offres"]
    sectors = df_pareto.sort_values(["nb_offres", "industry_name"], ascending=[False, True])["industry_name"].tolist()

    seg_order = ["Grands bassins", "Marchés juniors intermédiaires", "Marchés juniors secondaires", "Marchés juniors de niche"]
    seg_options = [ALL_SEGMENTS]
    if df_seg is not None and "segment" in df_seg.columns:
        df_seg["ordre"] = df_seg["segment"].map(lambda s: next((i for i, p in enumerate(seg_order) if s.startswith(p)), 9))
        seg_options += df_seg.sort_values("ordre")["segment"].drop_duplicates().tolist()

    with st.container(border=True, key="card_toolbar"):
        c_sec, c_seg, c_met, c_act = st.columns([2.4, 2.0, 1.7, 1.1], vertical_alignment="bottom")
        with c_sec:
            choice = st.selectbox(
                "Secteur d'activité", [ALL_SECTORS] + sectors, key="sector",
                format_func=lambda s: f"Tous les secteurs ({fmt(df_map.loc[df_map['industry_name'] == ALL_SECTORS, 'nb_offres'].sum())} offres)"
                if s == ALL_SECTORS else f"{s}  ({fmt(sector_counts[s])} offres)",
                help="Filtre la carte, les indicateurs KPI et le classement des États.",
            )
        with c_seg:
            seg_choice = st.selectbox(
                "Segment de marché (K-Means)", seg_options, key="segment_filter",
                help="Filtre les États selon la typologie K-Means construite au Jour 4.",
            )
        with c_met:
            map_metric = st.selectbox(
                "Indicateur cartographique",
                ["Volume d'offres", "Salaire médian ($/an)"],
                key="map_metric",
                help="Bascule la coloration de la carte et le classement entre volume d'offres et salaire médian.",
            )

        sel = df_map[df_map["industry_name"] == choice].copy()
        known = sel[sel["state_code"] != "NA"].copy()
        if df_seg is not None and seg_choice != ALL_SEGMENTS:
            allowed_states = set(df_seg.loc[df_seg["segment"] == seg_choice, "state_code"])
            known = known[known["state_code"].isin(allowed_states)].copy()

        with c_act:
            csv_export = known.sort_values("nb_offres", ascending=False)[
                ["state_code", "state_name", "industry_name", "nb_offres", "salaire_median_usd"]
            ].to_csv(index=False).encode("utf-8")
            st.download_button(
                "Exporter CSV",
                data=csv_export,
                file_name=f"offres_juniors_{choice.lower().replace(' ', '_')[:24]}.csv",
                mime="text/csv",
                icon=":material/download:",
                width="stretch",
            )

    total_sector = int(sel["nb_offres"].sum())
    unknown = int(sel.loc[sel["state_code"] == "NA", "nb_offres"].sum()) if seg_choice == ALL_SEGMENTS else 0
    located = int(known["nb_offres"].sum())
    total = located + unknown
    zones = int((known["nb_offres"] > 0).sum())
    zone_denom = len(known) if seg_choice != ALL_SEGMENTS and len(known) else N_ZONES

    # Salaire médian du périmètre sélectionné
    if choice == ALL_SECTORS:
        med_sal = float(known["salaire_median_usd"].dropna().median()) if known["salaire_median_usd"].notna().any() else US_MEDIAN_SALARY_REF
    else:
        row_p = df_pareto[df_pareto["industry_name"] == choice]
        med_sal = float(row_p["salaire_median_usd"].iloc[0]) if len(row_p) and pd.notna(row_p["salaire_median_usd"].iloc[0]) else (
            float(known["salaire_median_usd"].dropna().median()) if known["salaire_median_usd"].notna().any() else float("nan")
        )
    sal_diff_pct = ((med_sal - US_MEDIAN_SALARY_REF) / US_MEDIAN_SALARY_REF * 100) if pd.notna(med_sal) else 0.0
    sal_badge = "Réf. US" if choice == ALL_SECTORS or pd.isna(med_sal) else f"{'+' if sal_diff_pct >= 0 else ''}{pct(sal_diff_pct, 0)} vs US"

    def kpi(key, label, value_num, display_val, sub, tone, badge_text=""):
        badge_html = f'<span class="badge">{badge_text}</span>' if badge_text else ""
        return (
            f'<div class="kpi t-{tone}" data-kpi="{key}" data-value="{value_num}">'
            f'<div class="kpi-head"><div class="lbl"><span class="dot"></span>{label}</div>{badge_html}</div>'
            f'<div class="val">{display_val}</div>'
            f'<div class="sub">{sub}</div></div>'
        )

    st.html(
        '<div class="kpi-grid">'
        + kpi("total", "Offres juniors", total, fmt(total),
              "temps plein, offres distinctes" if seg_choice == ALL_SEGMENTS else f"filtrées ({seg_choice.split(' (')[0]})",
              "blue", "Entry · FT")
        + kpi("located", "Localisées", located, fmt(located),
              f"{pct(located / total * 100 if total else 0)} rattachées à un État US",
              "aqua", pct(located / total * 100 if total else 0, 0))
        + kpi("unknown", "Sans État identifié", unknown, fmt(unknown),
              f"{pct(unknown / total_sector * 100 if total_sector else 0)} · ex. « United States »",
              "orange", "Non réparti")
        + kpi("zones", "Zones couvertes", zones, f"{fmt(zones)} / {zone_denom}",
              "États actifs (50 États + DC)",
              "violet", pct(zones / max(zone_denom, 1) * 100, 0))
        + kpi("salary", "Salaire médian", int(round(med_sal)) if pd.notna(med_sal) else 0, money(med_sal),
              "médiane annuelle (réf. US : 55 110 $)",
              "teal", sal_badge)
        + "</div>"
    )

    # ---- Podium rapide des 3 premiers États du filtre courant ----
    top3 = known[known["nb_offres"] > 0].sort_values(["nb_offres", "state_name"], ascending=[False, True]).head(3)
    if len(top3):
        podium_items = []
        for idx, r in enumerate(top3.itertuples(), start=1):
            share_s = pct(r.nb_offres / located * 100 if located else 0)
            podium_items.append(
                f'<div class="podium-item">'
                f'<div class="podium-rank">#{idx}</div>'
                f'<div class="podium-body">'
                f'<div class="podium-title">{r.state_name} ({r.state_code})</div>'
                f'<div class="podium-meta"><b>{fmt(r.nb_offres)} offres</b> ({share_s}) · Médiane : <b>{money(r.salaire_median_usd)}</b></div>'
                f'</div></div>'
            )
        st.html('<div class="podium-strip">' + "".join(podium_items) + "</div>")

    # ---- Carte + classement des États ----
    by_salary = map_metric == "Salaire médian ($/an)"
    col_map, col_rank = st.columns([3, 2], gap="large")
    with col_map, st.container(border=True, key="card_map"):
        st.subheader("Répartition par État" if not by_salary else "Salaire médian junior par État ($/an)")
        z_vals = known["salaire_median_usd"] if by_salary else known["nb_offres"]
        cbar_title = "Salaire ($)" if by_salary else "Offres"
        hover = [
            f"<b>{r.state_name} ({r.state_code})</b><br>"
            f"Offres juniors : <b>{fmt(r.nb_offres)}</b> ({pct(r.nb_offres / located * 100 if located else 0)})"
            f"<br>Salaire médian : <b>{money(r.salaire_median_usd)}</b>"
            for r in known.itertuples()
        ]
        fig = go.Figure(go.Choropleth(
            locations=known["state_code"], z=z_vals, locationmode="USA-states",
            colorscale=[[i / (len(T["seq"]) - 1), c] for i, c in enumerate(T["seq"])],
            marker_line_color=T["surface"], marker_line_width=1.1, hovertext=hover, hoverinfo="text",
            colorbar=dict(title=dict(text=cbar_title, font=dict(color=T["ink2"], size=12)), thickness=11, len=0.72,
                          outlinewidth=0, tickfont=dict(color=T["ink2"], size=11), x=1.0),
        ))
        style(fig, 470, geo=dict(scope="usa", bgcolor="rgba(0,0,0,0)", showlakes=False, landcolor=T["land"],
                                 subunitcolor=T["surface"], showland=True))
        fig.update_layout(dragmode=False)
        show(fig, "map")
        st.caption("Gris : aucune donnée pour l'État dans le filtre actif. Survolez un État pour inspecter volume, part (%) et salaire médian.")
        sql_box(SQL_MAP, "map")

    with col_rank, st.container(border=True, key="card_rank"):
        if by_salary:
            st.subheader("Top 12 des États (par salaire médian)")
            top = known[known["salaire_median_usd"].notna()].sort_values(
                ["salaire_median_usd", "nb_offres"], ascending=[False, False]
            ).head(12)
            bar_vals = top["salaire_median_usd"].tolist()
            bar_texts = [f"{money(r.salaire_median_usd)} · {fmt(r.nb_offres)} off." for r in top.itertuples()]
            bar_color = TONES["aqua"]
        else:
            st.subheader("Top 12 des États (par volume d'offres)")
            top = known.sort_values(["nb_offres", "state_name"], ascending=[False, True]).head(12)
            bar_vals = top["nb_offres"].tolist()
            bar_texts = [f"{fmt(v)} · {pct(v / located * 100 if located else 0)}" for v in top["nb_offres"]]
            bar_color = T["accent"]

        fig = hbar(
            top["state_name"].tolist(),
            bar_vals,
            bar_texts,
            [f"<b>{r.state_name}</b><br>{fmt(r.nb_offres)} offres ({pct(r.nb_offres / located * 100 if located else 0)})"
             f"<br>Salaire médian : {money(r.salaire_median_usd)}"
             for r in top.itertuples()],
            bar_color,
            470,
        )
        show(fig, "states")
        st.caption("Part (%) calculée sur les offres localisées du filtre courant.")
        sql_box(SQL_TOP_STATES, "states")

    # ==========================================================================
    st.header("Concentration sectorielle & spécialisation des États")
    col_sec, col_dom = st.columns([1, 1], gap="large")
    with col_sec, st.container(border=True, key="card_sectors"):
        st.subheader("Les 15 secteurs qui recrutent le plus de juniors")
        top_s = df_pareto.sort_values(["rang", "industry_name"]).head(15)
        if choice != ALL_SECTORS and choice not in top_s["industry_name"].values:
            top_s = pd.concat([top_s, df_pareto[df_pareto["industry_name"] == choice]])
        colors = [T["accent"] if choice in (ALL_SECTORS, s) else T["muted"] for s in top_s["industry_name"]]
        fig = hbar(
            top_s["industry_name"].tolist(),
            top_s["nb_offres"].tolist(),
            [f"{fmt(r.nb_offres)} · {pct(r.part_offres_juniors_pct)}" for r in top_s.itertuples()],
            [f"<b>{r.industry_name}</b><br>Rang #{r.rang} · {fmt(r.nb_offres)} offres"
             f"<br>{pct(r.part_offres_juniors_pct)} des offres juniors distinctes"
             f"<br>Cumul Pareto : <b>{pct(r.pareto_cumul_pct)}</b>"
             f"<br>Présent dans {r.nb_etats} États · Salaire médian : <b>{money(r.salaire_median_usd)}</b>"
             for r in top_s.itertuples()],
            colors,
            560,
        )
        show(fig, "sectors")
        n_80 = int((df_pareto["pareto_cumul_pct"] <= 80).sum()) + 1
        st.html(
            f'<p class="note"><b>Loi de Pareto (80/20) :</b> seulement <b>{n_80} secteurs sur {len(df_pareto)}</b> '
            f'concentrent 80 % des affectations offre-secteur. Une offre pouvant relever de <b>jusqu\'à 3 secteurs</b>, '
            'les parts individuelles se recouvrent ; « Tous secteurs » déduplique chaque offre (`COUNT(DISTINCT job_id)`).</p>'
        )
        sql_box(SQL_PARETO, "pareto")

    with col_dom, st.container(border=True, key="card_dominant"):
        st.subheader("Secteur n°1 (dominant) par État")
        dom = df_map[(df_map["rang_secteur_dans_etat"] == 1) & (df_map["state_code"] != "NA")].copy()
        tot_state = df_map[(df_map["industry_name"] == ALL_SECTORS)][["state_code", "nb_offres", "salaire_median_usd"]].rename(
            columns={"nb_offres": "total_etat", "salaire_median_usd": "salaire_etat"}
        )
        dom = dom.merge(tot_state, on="state_code", how="left")
        dom["part"] = (dom["nb_offres"] / dom["total_etat"] * 100).round(1)
        search_q = st.text_input(
            "Filtrer un État ou un secteur dominant",
            value="",
            placeholder="Ex. Texas, California, Hospitals, Retail…",
            key="dom_search",
            label_visibility="collapsed",
        )
        if search_q.strip():
            q_low = search_q.strip().lower()
            dom = dom[
                dom["state_name"].str.lower().str.contains(q_low, na=False)
                | dom["industry_name"].str.lower().str.contains(q_low, na=False)
                | dom["state_code"].str.lower().str.contains(q_low, na=False)
            ]
        table = dom.sort_values("total_etat", ascending=False)[
            ["state_name", "industry_name", "nb_offres", "part", "total_etat", "salaire_etat"]
        ]
        st.dataframe(
            table, hide_index=True, width="stretch", height=510,
            column_config={
                "state_name": st.column_config.TextColumn("État", width=110),
                "industry_name": st.column_config.TextColumn("Secteur dominant (#1)", width=175),
                "nb_offres": st.column_config.NumberColumn("Offres #1", format="localized", width=75,
                                                           help="Offres juniors du secteur dominant dans l'État"),
                "part": st.column_config.ProgressColumn("Part (%)", format="%.1f %%", min_value=0, max_value=40, width=90,
                                                        help="Part du secteur dominant dans les offres juniors de l'État"),
                "total_etat": st.column_config.NumberColumn("Total État", format="localized", width=80,
                                                            help="Offres juniors temps plein de l'État, tous secteurs"),
                "salaire_etat": st.column_config.NumberColumn("Médiane ($)", format="$%d", width=85,
                                                              help="Salaire annuel médian junior de l'État"),
            },
        )
        st.caption("Trié par volume total d'offres juniors de l'État. Utilisez le champ ci-dessus pour filtrer instantanément.")
        sql_box(SQL_DOMINANT, "dominant")

    # ==========================================================================
    st.header("Analyses complémentaires (Dynamique, Qualité & Clustering K-Means)")
    tab_trend, tab_quality, tab_seg = st.tabs([
        "Tendance hebdomadaire (LAG & Moyenne glissante)",
        "Fiabilité du rattachement géographique",
        "Segmentation K-Means des États (k = 4)",
    ])
    with tab_trend:
        if df_trend is None:
            st.info("Table Gold de tendance absente (J3 §3).")
        else:
            d = df_trend.copy()
            d["semaine"] = pd.to_datetime(d["semaine"])
            fig = go.Figure()
            fig.add_trace(go.Bar(
                x=d["semaine"], y=d["nb_offres_juniors_ft"], name="Offres juniors (hebdo)",
                marker=dict(color=T["accent"], cornerradius=4, opacity=0.85),
                hovertext=[
                    f"<b>Semaine du {r.semaine:%d/%m/%Y}</b><br>"
                    f"Offres juniors FT : <b>{fmt(r.nb_offres_juniors_ft)}</b><br>"
                    f"Moyenne glissante 3 sem. : <b>{fmt(r.moyenne_glissante_3s)}</b><br>"
                    f"Part parmi le temps plein : <b>{pct(r.part_juniors_pct)}</b>"
                    for r in d.itertuples()
                ],
                hoverinfo="text",
            ))
            if "moyenne_glissante_3s" in d.columns:
                fig.add_trace(go.Scatter(
                    x=d["semaine"], y=d["moyenne_glissante_3s"], name="Moyenne glissante (3 sem.)",
                    mode="lines+markers",
                    line=dict(color=TONES["aqua"], width=2.8),
                    marker=dict(size=6, color=TONES["aqua"]),
                    hoverinfo="skip",
                ))
            style(fig, 350, bargap=0.25, showlegend=True,
                  legend=dict(orientation="h", y=1.11, x=0, font=dict(color=T["ink"], size=12)))
            fig.update_xaxes(showgrid=False, tickformat="%d/%m/%y", title_text="Semaine de publication")
            fig.update_yaxes(title_text="Offres juniors", tickfont=dict(color=T["ink2"]))
            show(fig, "trend")
            last = d.iloc[-1]
            st.html(
                f'<p class="note">Le dataset est un <b>instantané de collecte</b> : les offres se concentrent sur les dernières semaines '
                f'(semaine du <b>{last.semaine:%d/%m/%Y}</b> : <b>{fmt(last.nb_offres_juniors_ft)} offres</b>). '
                f'En revanche, la part des juniors parmi les offres à temps plein reste stable autour de '
                f'<b>{pct(d.tail(4)["part_juniors_pct"].mean(), 1)}</b>.</p>'
            )
            sql_box(SQL_TREND, "trend")

    with tab_quality:
        try:
            q = load_gold_table(GOLD_QUALITY)
        except Exception:
            q = None
        if q is None:
            st.info("Table Gold de qualité absente (J3 §4).")
        else:
            labels = {
                "location_code": "1. Suffixe « Ville, ST » dans la localisation",
                "location_name": "2. Nom complet d'État dans la localisation",
                "fips": "3. Préfixe du code comté FIPS",
                "non_identifie": "4. Non identifié (« United States », sans FIPS)",
            }
            by_src = q.groupby("state_source", as_index=False)["nb_offres"].sum()
            by_src["ordre"] = by_src["state_source"].map({k: i for i, k in enumerate(labels)})
            by_src = by_src.sort_values("ordre")
            tot = by_src["nb_offres"].sum()
            colq, colm = st.columns([3, 2], gap="large")
            with colq, st.container(border=True, key="card_quality"):
                st.subheader("Méthode de rattachement à un État")
                fig = hbar(
                    [labels.get(s, s) for s in by_src["state_source"]],
                    by_src["nb_offres"].tolist(),
                    [f"{fmt(v)} · {pct(v / tot * 100)}" for v in by_src["nb_offres"]],
                    [f"<b>{labels.get(s, s)}</b><br>{fmt(v)} offres ({pct(v / tot * 100)})"
                     for s, v in zip(by_src["state_source"], by_src["nb_offres"])],
                    [T["muted"] if s == "non_identifie" else T["accent"] for s in by_src["state_source"]],
                    240,
                )
                show(fig, "quality")
                sql_box(SQL_QUALITY, "quality")
            with colm:
                comp = int(q[q["state_check"] != "non_comparable"]["nb_offres"].sum())
                conc = int(q[q["state_check"] == "concordant"]["nb_offres"].sum())
                st.subheader("Audit de concordance FIPS")
                st.html(
                    '<div class="kpi-grid">'
                    f'<div class="kpi t-aqua" data-kpi="concordance">'
                    f'<div class="kpi-head"><div class="lbl"><span class="dot"></span>Localisation = FIPS</div>'
                    f'<span class="badge">Audit J2/J3</span></div>'
                    f'<div class="val">{pct(conc / comp * 100 if comp else 0, 0)}</div>'
                    f'<div class="sub">{fmt(conc)} offres concordantes sur {fmt(comp)} comparables</div></div></div>'
                )
                st.html(
                    '<p class="note">Lorsque la localisation textuelle et le code comté FIPS sont tous deux présents, '
                    'ils désignent le <b>même État dans 100 % des cas</b>, validant la fiabilité de l\'extraction.</p>'
                )

    with tab_seg:
        if df_seg is None:
            st.info("Table Gold de segmentation absente (J4 §2).")
        else:
            seg = df_seg.copy()
            seg["ordre"] = seg["segment"].map(lambda s: next((i for i, p in enumerate(seg_order) if s.startswith(p)), 9))
            names = seg.sort_values("ordre")["segment"].drop_duplicates().tolist()

            col_smap, col_sscat = st.columns([3, 2], gap="large")
            with col_smap, st.container(border=True, key="card_seg_map"):
                st.subheader("Carte des 4 clusters d'États (K-Means)")
                fig = go.Figure()
                for i, name in enumerate(names):
                    part = seg[seg["segment"] == name]
                    color = T["ordinal"][min(i, len(T["ordinal"]) - 1)]
                    fig.add_trace(go.Choropleth(
                        locations=part["state_code"], z=[i] * len(part), locationmode="USA-states", name=name,
                        colorscale=[[0, color], [1, color]], showscale=False, showlegend=True,
                        marker_line_color=T["surface"], marker_line_width=1.1, hoverinfo="text",
                        hovertext=[
                            f"<b>{r.state_name} ({r.state_code})</b><br>{name}<br>"
                            f"{fmt(r.nb_offres_juniors_ft)} offres juniors · {pct(r.part_juniors_ft_pct)} du temps plein"
                            f"<br>Salaire médian : {money(r.salaire_median_junior_usd)}"
                            for r in part.itertuples()
                        ],
                    ))
                style(fig, 420, geo=dict(scope="usa", bgcolor="rgba(0,0,0,0)", showlakes=False, landcolor=T["land"],
                                         subunitcolor=T["surface"]),
                      showlegend=True, legend=dict(orientation="h", y=-0.03, x=0, font=dict(color=T["ink"], size=11)))
                fig.update_layout(dragmode=False)
                show(fig, "segments")

            with col_sscat, st.container(border=True, key="card_seg_scatter"):
                st.subheader("Volume vs Salaire médian par État")
                fig_sc = go.Figure()
                for i, name in enumerate(names):
                    part = seg[seg["segment"] == name]
                    color = T["ordinal"][min(i, len(T["ordinal"]) - 1)]
                    short_name = name.split(" (")[0]
                    fig_sc.add_trace(go.Scatter(
                        x=part["nb_offres_juniors_ft"],
                        y=part["salaire_median_junior_usd"],
                        mode="markers+text",
                        name=short_name,
                        text=part["state_code"],
                        textposition="top center",
                        textfont=dict(size=10, color=T["ink2"]),
                        marker=dict(size=11, color=color, opacity=0.88, line=dict(width=1, color=T["surface"])),
                        hovertext=[
                            f"<b>{r.state_name} ({r.state_code})</b><br>{name}<br>"
                            f"Offres juniors : <b>{fmt(r.nb_offres_juniors_ft)}</b><br>"
                            f"Salaire médian : <b>{money(r.salaire_median_junior_usd)}</b><br>"
                            f"Part juniors : <b>{pct(r.part_juniors_ft_pct)}</b>"
                            for r in part.itertuples()
                        ],
                        hoverinfo="text",
                    ))
                style(fig_sc, 420, showlegend=True,
                      legend=dict(orientation="h", y=-0.18, x=0, font=dict(color=T["ink"], size=11)))
                fig_sc.update_xaxes(title_text="Offres juniors FT (échelle log)", type="log")
                fig_sc.update_yaxes(title_text="Salaire médian annuel ($)")
                show(fig_sc, "segments_scatter")

            prof = (
                seg.groupby(["ordre", "segment"], as_index=False)
                .agg(
                    etats=("state_code", lambda s: ", ".join(sorted(s))),
                    n=("state_code", "size"),
                    offres=("nb_offres_juniors_ft", "median"),
                    part=("part_juniors_ft_pct", "median"),
                    salaire=("salaire_median_junior_usd", "median"),
                )
                .sort_values("ordre").drop(columns="ordre")
            )
            st.dataframe(prof, hide_index=True, width="stretch", column_config={
                "segment": "Segment (K-Means, k = 4)",
                "etats": "États appartenant au cluster",
                "n": st.column_config.NumberColumn("Nb États"),
                "offres": st.column_config.NumberColumn("Offres juniors (méd.)", format="localized"),
                "part": st.column_config.ProgressColumn("Part juniors (méd.)", format="%.1f %%", min_value=0, max_value=45),
                "salaire": st.column_config.NumberColumn("Salaire médian ($)", format="$%d"),
            })
            sql_box(SQL_SEGMENTS, "segments")


# ==============================================================================
# Page 2 — Méthodologie (soutenance)
# ==============================================================================
def page_method():
    st.html(
        '<div class="hero">'
        '<div class="hero-top">'
        '<span class="eyebrow">Soutenance & Audit Technique</span>'
        '<span class="eyebrow">Jours 1 → 4 · HDFS · PySpark · Delta Lake · SciPy</span>'
        '</div>'
        '<h1>Méthodologie, Rigueur Statistique & Architecture Lakehouse</h1>'
        '<p class="scope">Traçabilité complète du pipeline Médaillon (Bronze → Silver → Gold), des requêtes Spark SQL '
        'et des 4 tests d\'hypothèses non-paramétriques.</p>'
        '</div>'
    )

    st.html(
        '<div class="arch-flow">'
        '<div class="arch-step"><div class="step-tag">Jour 1 · Couche Bronze</div>'
        '<div class="step-title">HDFS & Ingestion Brut Delta</div>'
        '<p class="step-desc">Blocs HDFS de 16 Mo (réplication 2 sur 3 DataNodes). Lecture CSV <code>multiLine=true</code> '
        'préservant les <b>123 849 offres</b> sans cassure de lignes + colonnes de lignage.</p></div>'
        '<div class="arch-step"><div class="step-tag">Jour 2 · Couche Silver</div>'
        '<div class="step-title">Jointures Broadcast & ACID</div>'
        '<p class="step-desc">Dédoublonnage, typage fort, <code>BroadcastHashJoin</code> sans explosion N-à-M, '
        'résolution d\'État en 3 niveaux (100 % concordant FIPS), <code>MERGE INTO</code> et Time Travel.</p></div>'
        '<div class="arch-step"><div class="step-tag">Jour 3 · Couche Gold</div>'
        '<div class="step-title">Spark SQL Avancé &OPTIMIZE</div>'
        '<p class="step-desc">Fenêtrage SQL (<code>DENSE_RANK</code>, Pareto cumulé, <code>ROW_NUMBER</code>, <code>LAG</code>, '
        'moyenne glissante) et indicateurs robustes (<code>PERCENTILE_APPROX</code> médiane & IQR).</p></div>'
        '<div class="arch-step"><div class="step-tag">Jour 4 · SciPy & Streamlit</div>'
        '<div class="step-title">Tests d\'Hypothèses & K-Means</div>'
        '<p class="step-desc">Kruskal-Wallis, χ², Mann-Whitney U, Spearman et clustering K-Means (<code>log1p</code> + '
        '<code>StandardScaler</code>, k=4) exposés à faible latence.</p></div>'
        '</div>'
    )

    t_def, t_sql, t_stats, t_arch = st.tabs([
        "Définitions & Périmètre",
        "Requêtes Spark SQL Gold",
        "Tests statistiques & K-Means (J3/J4)",
        "État des tables HDFS & Delta Lake",
    ])
    with t_def:
        st.markdown("""
**Périmètre métier** — `formatted_experience_level = 'Entry level'` **et** `formatted_work_type = 'Full-time'`
(dataset Kaggle `arshkon/linkedin-job-postings`, 123 849 offres distinctes au total, dont **29 399 offres juniors à temps plein**). Comptage systématique en **offres distinctes** (`COUNT(DISTINCT job_id)`).

**Secteur d'activité** — table pont `job_industries` (jusqu'à 3 secteurs par offre) jointe au référentiel `mappings/industries` (286 secteurs actifs).
Une offre multi-secteurs est comptée dans chacun de ses secteurs ; la vue globale « Tous secteurs » est calculée séparément à partir de `v_junior_jobs` (1 ligne par offre distincte).

**Rattachement géographique à un État US** — cascade déterministe par ordre de fiabilité, tracée dans `state_source` :
1. **Suffixe `Ville, ST`** parmi les 51 codes USPS valides (50 États + DC) — **94,3 %** des offres ;
2. **Nom complet d'État** dans un segment de la localisation (« Austin, **Texas** Metropolitan Area ») — **0,4 %** ;
3. **Préfixe du code comté FIPS** à 5 chiffres ;
4. **Non identifié (`NA`)** lorsque la localisation indique uniquement « United States » sans FIPS (**5,3 %**, soit 1 554 offres) : affiché en toute transparence dans un KPI dédié plutôt que réparti arbitrairement.

**Isolation du test ACID** — l'offre synthétique `job_id = 9999999999` insérée par le test `MERGE INTO` (J2 §3.2) est exclue via la lecture par *Time Travel* (`versionAsOf = 0`) et filtrage explicite.
""")
    with t_sql:
        for title, sql in [
            ("1. Carte choroplèthe et KPI par État × Secteur", SQL_MAP),
            ("2. Classement des secteurs et courbe de Pareto", SQL_PARETO),
            ("3. Secteur dominant (#1) par État", SQL_DOMINANT),
            ("4. Tendance hebdomadaire (LAG & moyenne glissante 3 semaines)", SQL_TREND),
            ("5. Audit de fiabilité et concordance FIPS", SQL_QUALITY),
            ("6. Préparation de la segmentation K-Means des États", SQL_SEGMENTS),
        ]:
            st.markdown(f"**{title}**")
            st.code(sql, language="sql")
    with t_stats:
        st.html(
            '<div class="stat-grid">'
            '<div class="stat-card">'
            '<div class="stat-top"><span class="stat-name">1. Test de Kruskal-Wallis</span>'
            '<span class="verdict ok">H₀ rejetée · Effet modéré</span></div>'
            '<div class="stat-q">Le salaire annuel junior varie-t-il selon le secteur (Top 5) ?</div>'
            '<div class="stat-metrics">H = 373,3 · p ≈ 1,6×10⁻⁷⁹ · ε² = 0,13</div>'
            '<div class="stat-takeaway">Écart significatif entre secteurs (ex. Retail vs IT/Hospitals), justifiant la comparaison des médianes sectorielles.</div>'
            '</div>'
            '<div class="stat-card">'
            '<div class="stat-top"><span class="stat-name">2. Test du χ² d\'indépendance</span>'
            '<span class="verdict ok">H₀ rejetée · Effet très faible</span></div>'
            '<div class="stat-q">La part d\'offres juniors dépend-elle de la grande région US ?</div>'
            '<div class="stat-metrics">χ² = 142,6 (ddl = 3) · p ≈ 10⁻³⁰ · V de Cramér = 0,04</div>'
            '<div class="stat-takeaway">Dépendance statistiquement détectable grâce au grand échantillon, mais quasi uniforme en pratique (29 % à 34 %).</div>'
            '</div>'
            '<div class="stat-card">'
            '<div class="stat-top"><span class="stat-name">3. Test de Mann-Whitney U</span>'
            '<span class="verdict ok">H₀ rejetée · Effet moyen</span></div>'
            '<div class="stat-q">Le télétravail rémunère-t-il mieux les profils juniors ?</div>'
            '<div class="stat-metrics">Médiane Remote : 79 500 $ vs Sur site : 54 080 $ · p ≈ 4,7×10⁻⁴³ · |r| = 0,37</div>'
            '<div class="stat-takeaway">Les offres juniors éligibles au télétravail (concentrées dans la Tech/Finance) offrent +47 % sur la médiane salariale.</div>'
            '</div>'
            '<div class="stat-card">'
            '<div class="stat-top"><span class="stat-name">4. Corrélation de Spearman</span>'
            '<span class="verdict neutral">H₀ non rejetée (p = 0,20)</span></div>'
            '<div class="stat-q">Les États ayant le plus d\'offres juniors paient-ils mieux ?</div>'
            '<div class="stat-metrics">ρ = +0,20 · p = 0,20 (sur 44 États ayant ≥ 20 salaires)</div>'
            '<div class="stat-takeaway">Absence de lien monotone significatif : un grand volume d\'offres (ex. Texas, Floride) n\'implique pas un salaire médian supérieur.</div>'
            '</div>'
            '</div>'
        )
        st.markdown("""
**Pourquoi la Médiane (`PERCENTILE_APPROX`) et l'IQR plutôt que la Moyenne ? (J3 §1)**

| Variable analysée | Effectif ($n$) | Skewness | Moyenne | Médiane (P50) | Conclusion statistique |
|---|---|---|---|---|---|
| **Offres juniors par État** | 51 zones | **+2,07** | 546 offres | **344 offres** | Forte asymétrie droite tirée par TX, CA, FL, NY |
| **Offres juniors par secteur** | 286 secteurs | **+8,89** | 124 offres | **11 offres** | Ultra-concentration de Pareto sur le Top 15 |
| **Salaire annuel junior ($)** | 7 197 offres | **+2,54** | 67 594 $ | **55 110 $** | Moyenne gonflée de +22,6 % par la queue haute |
""")
    with t_arch:
        st.markdown("""
**Architecture Médaillon distribuée sur HDFS** — `1 NameNode` + `3 DataNodes`, `dfs.blocksize = 16 Mo`, `dfs.replication = 2`.
- **Couche Bronze (`/lakehouse/bronze/`)** : 6 tables Delta (`postings`, `companies`, `salaries`, `job_skills`, `job_industries`, `industries`) ingérées avec `multiLine=true` et contrôle automatique d'intégrité des clés.
- **Couche Silver (`/lakehouse/silver/`)** : `linkedin_jobs_enriched` (123 849 offres, jointures `BroadcastHashJoin`, tests ACID `_delta_log`, *Schema Enforcement*, `MERGE INTO`, *Time Travel*) et `linkedin_jobs_state_industry` (212 315 lignes offre × secteur).
- **Couche Gold (`/lakehouse/gold/`)** : 5 tables Delta pré-agrégées et compactées (`OPTIMIZE`), **seules sources lues par ce dashboard Streamlit**.
""")
        try:
            st.dataframe(delta_details(), hide_index=True, width="stretch", column_config={
                "Taille (Ko)": st.column_config.NumberColumn(format="%.1f"),
                "Dernière écriture": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm"),
            })
            st.caption("Métadonnées interrogées en direct via `DESCRIBE DETAIL` et `DESCRIBE HISTORY` sur `/lakehouse/gold/*`.")
        except Exception as exc:
            st.info(f"Détails Delta indisponibles ({exc.__class__.__name__}).")


nav = st.navigation(
    [st.Page(page_overview, title="Vue d'ensemble", icon=":material/map:", default=True),
     st.Page(page_method, title="Méthodologie", icon=":material/menu_book:")],
    position="top",
)
nav.run()
