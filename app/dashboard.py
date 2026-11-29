"""Dashboard Streamlit — offres LinkedIn juniors à temps plein (couche Gold, HDFS + Delta Lake).

Design System adapté de « Alignly — HR Management Dashboard » (Dribbble) :
- Palette signature : Sage Mint (#7bc67e), Deep Petrol Slate (#3d6b82), Cool Bento Surface (#f3f6f8), Pure Canvas (#ffffff).
- Cartes Bento harmonisées (rayon 24px, hauteurs alignées, sans bordures néon ni liserés multicolores).
- Le dashboard ne lit QUE des tables pré-calculées de /lakehouse/gold/ (consigne J4).
"""
from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from pyspark.sql import SparkSession

st.set_page_config(
    page_title="Alignly · Offres Juniors LinkedIn Lakehouse",
    page_icon=":material/work:",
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
# Design System « Alignly HR » (Sage Mint + Deep Petrol + Soft Bento Cards)
# ==============================================================================
THEMES = {
    "light": dict(
        canvas="#ffffff",
        card="#f3f6f8",
        card_inner="#ffffff",
        petrol="#3d6b82",
        petrol_dark="#2b5063",
        petrol_soft="#e4eef3",
        sage="#7bc67e",
        sage_dark="#2e7d32",
        sage_soft="#e6f5e7",
        amber_soft="#fef3c7",
        amber_ink="#b45309",
        ink="#111827",
        ink2="#6b7280",
        ink3="#9ca3af",
        grid="#e5e9ed",
        axis="#cfd8df",
        border="rgba(17,24,39,0.06)",
        accent="#3d6b82",
        muted="#d5dde3",
        land="#eaeff3",
        aqua="#7bc67e",
        seq=["#e4eef3", "#c3d9e4", "#9abdd0", "#6f9eb8", "#4f819c", "#3d6b82", "#26495c"],
        ordinal=["#7bc67e", "#3d6b82", "#6899b0", "#a3b8c4"],
    ),
    "dark": dict(
        canvas="#0d131a",
        card="#151f28",
        card_inner="#1c2834",
        petrol="#4b839e",
        petrol_dark="#3d6b82",
        petrol_soft="rgba(75,131,158,0.18)",
        sage="#7bc67e",
        sage_dark="#a7e0a9",
        sage_soft="rgba(123,198,126,0.18)",
        amber_soft="rgba(245,158,11,0.16)",
        amber_ink="#fbbf24",
        ink="#f3f4f6",
        ink2="#9ca3af",
        ink3="#6b7280",
        grid="#243240",
        axis="#334556",
        border="rgba(255,255,255,0.07)",
        accent="#5b9bd5",
        muted="#2c3b4a",
        land="#1d2935",
        aqua="#7bc67e",
        seq=["#1b2e3b", "#244052", "#2e546b", "#3d6b82", "#5689a3", "#7eb0c9", "#b6d8e8"],
        ordinal=["#7bc67e", "#4b839e", "#76a7bf", "#526675"],
    ),
}
try:
    MODE = "dark" if st.context.theme.type == "dark" else "light"
except Exception:
    MODE = "light"
T = THEMES[MODE]
FONT = "'Plus Jakarta Sans', Inter, 'Segoe UI', system-ui, -apple-system, sans-serif"

st.html(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@400;500;600;700;800&display=swap');

.stApp, .stMarkdown, .stCaption, h1, h2, h3, h4, label, button, input {{
    font-family: {FONT};
}}
.block-container {{
    max-width: 1420px;
    padding-top: 3.2rem;
    padding-bottom: 3rem;
}}
.stApp {{
    background: {T['canvas']};
}}
[data-testid="stHeader"] {{
    background: transparent;
}}

/* ---- Top Navigation Pills (Style Alignly : Sage Green active pill + Soft Gray inactive pills) ---- */
[data-testid="stTopNavLink"] {{
    background: {T['card']} !important;
    border-radius: 999px !important;
    padding: 6px 18px !important;
    margin-right: 6px !important;
    font-weight: 600 !important;
    transition: all .18s ease !important;
}}
[data-testid="stTopNavLink"][aria-current="page"] {{
    background: {T['sage']} !important;
}}
[data-testid="stTopNavLink"][aria-current="page"],
[data-testid="stTopNavLink"][aria-current="page"] * {{
    color: #ffffff !important;
}}

/* ---- En-tête éditorial Alignly (Portal > Dashboard + Titre + Pilules d'action à droite) ---- */
.alignly-header {{
    display: flex;
    flex-wrap: wrap;
    align-items: flex-end;
    justify-content: space-between;
    gap: 16px;
    padding: 8px 4px 20px 4px;
    margin-bottom: 6px;
}}
.alignly-breadcrumb {{
    font-size: .82rem;
    font-weight: 500;
    color: {T['ink2']};
    margin-bottom: 6px;
    display: flex;
    align-items: center;
    gap: 6px;
}}
.alignly-breadcrumb b {{
    color: {T['ink']};
    font-weight: 600;
}}
.alignly-title {{
    font-size: 2.05rem !important;
    font-weight: 600 !important;
    color: {T['ink']} !important;
    letter-spacing: -0.025em !important;
    line-height: 1.18 !important;
    margin: 0 !important;
    padding: 0 !important;
}}
.alignly-sub {{
    color: {T['ink2']};
    font-size: .90rem;
    margin: 6px 0 0 0;
    line-height: 1.5;
}}
.alignly-sub b {{
    color: {T['ink']};
    font-weight: 600;
}}
.alignly-pills {{
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 10px;
}}
.pill-gray {{
    display: inline-flex;
    align-items: center;
    gap: 7px;
    background: {T['card']};
    color: {T['ink']};
    font-size: .81rem;
    font-weight: 600;
    padding: 9px 16px;
    border-radius: 999px;
    border: 1px solid {T['border']};
}}
.pill-sage {{
    display: inline-flex;
    align-items: center;
    gap: 7px;
    background: {T['sage']};
    color: #ffffff;
    font-size: .81rem;
    font-weight: 600;
    padding: 9px 18px;
    border-radius: 999px;
    box-shadow: 0 4px 12px rgba(123,198,126,.28);
}}

/* ---- Titres de section Alignly ---- */
h2 {{
    font-size: 1.28rem !important;
    font-weight: 600 !important;
    color: {T['ink']} !important;
    letter-spacing: -0.015em !important;
    margin-top: 1.6rem !important;
    margin-bottom: .6rem !important;
}}
h3 {{
    font-size: 1.12rem !important;
    font-weight: 600 !important;
    color: {T['ink']} !important;
    letter-spacing: -0.01em !important;
    margin-bottom: .2rem !important;
}}

/* ---- Cartes Bento Alignly (Fond doux #f3f6f8, rayon 24px, zéro bordure criarde) ---- */
[class*="st-key-card"] {{
    background: {T['card']} !important;
    border-radius: 24px !important;
    border: 1px solid {T['border']} !important;
    padding: 20px 22px 14px !important;
    box-shadow: none !important;
}}
[class*="st-key-card_toolbar"] {{
    background: {T['card']} !important;
    border-radius: 20px !important;
    padding: 14px 18px 12px !important;
    margin-bottom: 16px !important;
}}

/* ---- En-tête interne de carte Bento (Sous-titre gris + Titre + Bouton flèche circulaire blanc) ---- */
.bento-head {{
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 12px;
    margin-bottom: 8px;
}}
.bento-eyebrow {{
    font-size: .78rem;
    font-weight: 500;
    color: {T['ink2']};
    margin-bottom: 2px;
}}
.bento-title {{
    font-size: 1.22rem;
    font-weight: 600;
    color: {T['ink']};
    letter-spacing: -0.015em;
    line-height: 1.25;
}}
.bento-arrow {{
    width: 34px;
    height: 34px;
    border-radius: 50%;
    background: {T['card_inner']};
    color: {T['ink']};
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: .95rem;
    font-weight: 600;
    flex: none;
    box-shadow: 0 2px 6px rgba(0,0,0,.04);
}}

/* ---- Grille KPI Harmonisée (5 cartes de hauteur strictement identique, style Alignly) ---- */
.kpi-grid {{
    display: grid;
    grid-template-columns: repeat(5, minmax(0, 1fr));
    gap: 14px;
    margin: .2rem 0 1.1rem 0;
    align-items: stretch;
}}
@media (max-width: 1100px) {{
    .kpi-grid {{
        grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
    }}
}}
.kpi {{
    background: {T['card']};
    border: 1px solid {T['border']};
    border-radius: 24px;
    padding: 18px 20px;
    min-height: 148px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    transition: transform .16s ease;
}}
.kpi:hover {{
    transform: translateY(-2px);
}}
.kpi.kpi-petrol {{
    background: {T['petrol']};
    border-color: {T['petrol']};
}}
.kpi-top {{
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
}}
.kpi-left {{
    display: flex;
    align-items: center;
    gap: 10px;
    min-width: 0;
}}
.kpi-icon {{
    width: 34px;
    height: 34px;
    border-radius: 50%;
    background: {T['petrol']};
    color: #ffffff;
    display: inline-flex;
    align-items: center;
    justify-content: center;
    font-size: .82rem;
    font-weight: 700;
    flex: none;
}}
.kpi.kpi-petrol .kpi-icon {{
    background: rgba(255,255,255,.18);
    color: #ffffff;
}}
.kpi .lbl {{
    color: {T['ink2']};
    font-size: .80rem;
    font-weight: 500;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}}
.kpi.kpi-petrol .lbl {{
    color: rgba(255,255,255,.85);
}}
.kpi .badge {{
    background: {T['sage']};
    color: #ffffff;
    font-size: .72rem;
    font-weight: 600;
    padding: 3px 10px;
    border-radius: 999px;
    white-space: nowrap;
    flex: none;
}}
.kpi .badge.badge-soft {{
    background: {T['card_inner']};
    color: {T['ink2']};
    border: 1px solid {T['border']};
}}
.kpi.kpi-petrol .badge {{
    background: {T['sage']};
    color: #ffffff;
}}
.kpi .val {{
    color: {T['ink']};
    font-size: 2.15rem;
    font-weight: 600;
    line-height: 1.1;
    margin: 12px 0 6px 0;
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
    letter-spacing: -0.03em;
}}
.kpi.kpi-petrol .val {{
    color: #ffffff;
}}
.kpi .sub {{
    color: {T['ink2']};
    font-size: .79rem;
    line-height: 1.35;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}}
.kpi.kpi-petrol .sub {{
    color: rgba(255,255,255,.78);
}}

/* ---- Liste / Podium Top 3 États (Style "Salaries and incentive" Alignly avec pilules statut) ---- */
.podium-strip {{
    display: grid;
    grid-template-columns: repeat(3, minmax(0, 1fr));
    gap: 14px;
    margin: 0 0 1.3rem 0;
}}
@media (max-width: 900px) {{
    .podium-strip {{
        grid-template-columns: 1fr;
    }}
}}
.podium-item {{
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    background: {T['card']};
    border: 1px solid {T['border']};
    border-radius: 20px;
    padding: 12px 16px;
}}
.podium-left {{
    display: flex;
    align-items: center;
    gap: 12px;
    min-width: 0;
}}
.podium-rank {{
    width: 36px;
    height: 36px;
    border-radius: 50%;
    display: flex;
    align-items: center;
    justify-content: center;
    font-weight: 700;
    font-size: .82rem;
    color: #ffffff;
    background: {T['petrol']};
    flex: none;
}}
.podium-item:first-child .podium-rank {{
    background: {T['sage']};
}}
.podium-title {{
    font-weight: 600;
    font-size: .92rem;
    color: {T['ink']};
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
}}
.podium-meta {{
    font-size: .79rem;
    color: {T['ink2']};
    margin-top: 2px;
    font-variant-numeric: tabular-nums;
}}
.status-pill {{
    display: inline-flex;
    align-items: center;
    gap: 6px;
    background: {T['card_inner']};
    border: 1px solid {T['border']};
    color: {T['sage_dark']};
    font-size: .75rem;
    font-weight: 600;
    padding: 4px 11px;
    border-radius: 999px;
    white-space: nowrap;
    flex: none;
}}
.status-dot {{
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: {T['sage']};
}}

/* ---- Note explicative sobre ---- */
.note {{
    color: {T['ink2']};
    font-size: .84rem;
    background: {T['card_inner']};
    border: 1px solid {T['border']};
    border-radius: 14px;
    padding: 10px 14px;
    margin: .4rem 0 .8rem 0;
    line-height: 1.5;
}}
.note b {{
    color: {T['ink']};
}}
[data-testid="stDataFrame"] {{
    border-radius: 16px;
    overflow: hidden;
}}

/* ---- Cartes Architecture & Tests Statistiques (Page Méthodologie — Harmonisation Bento) ---- */
.arch-flow {{
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 14px;
    margin: .6rem 0 1.5rem 0;
    align-items: stretch;
}}
@media (max-width: 1050px) {{
    .arch-flow {{
        grid-template-columns: repeat(auto-fit, minmax(240px, 1fr));
    }}
}}
.arch-step {{
    background: {T['card']};
    border: 1px solid {T['border']};
    border-radius: 24px;
    padding: 20px 20px 18px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
}}
.arch-step-head {{
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-bottom: 10px;
}}
.arch-step .step-tag {{
    font-size: .75rem;
    font-weight: 600;
    color: {T['ink2']};
}}
.arch-step .step-badge {{
    width: 28px;
    height: 28px;
    border-radius: 50%;
    background: {T['card_inner']};
    color: {T['petrol']};
    font-size: .78rem;
    font-weight: 700;
    display: inline-flex;
    align-items: center;
    justify-content: center;
}}
.arch-step:last-child .step-badge {{
    background: {T['sage']};
    color: #ffffff;
}}
.arch-step .step-title {{
    font-size: 1.05rem;
    font-weight: 600;
    color: {T['ink']};
    margin: 0 0 8px 0;
    letter-spacing: -0.01em;
}}
.arch-step .step-desc {{
    font-size: .83rem;
    color: {T['ink2']};
    line-height: 1.5;
    margin: 0;
}}

.stat-grid {{
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 14px;
    margin: .8rem 0 1.4rem 0;
    align-items: stretch;
}}
@media (max-width: 850px) {{
    .stat-grid {{
        grid-template-columns: 1fr;
    }}
}}
.stat-card {{
    background: {T['card']};
    border: 1px solid {T['border']};
    border-radius: 24px;
    padding: 20px 22px;
    display: flex;
    flex-direction: column;
    justify-content: space-between;
    gap: 10px;
}}
.stat-card .stat-top {{
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
}}
.stat-card .stat-name {{
    font-size: .80rem;
    font-weight: 500;
    color: {T['ink2']};
}}
.stat-card .verdict {{
    font-size: .73rem;
    font-weight: 600;
    padding: 4px 11px;
    border-radius: 999px;
    display: inline-flex;
    align-items: center;
    gap: 6px;
}}
.verdict.ok {{
    background: {T['card_inner']};
    color: {T['sage_dark']};
    border: 1px solid {T['border']};
}}
.verdict.neutral {{
    background: {T['card_inner']};
    color: {T['amber_ink']};
    border: 1px solid {T['border']};
}}
.stat-card .stat-q {{
    font-size: 1.05rem;
    font-weight: 600;
    color: {T['ink']};
    line-height: 1.35;
}}
.stat-card .stat-metrics {{
    font-size: .82rem;
    font-weight: 600;
    color: {T['petrol']};
    font-variant-numeric: tabular-nums;
    background: {T['card_inner']};
    padding: 8px 12px;
    border-radius: 12px;
    border: 1px solid {T['border']};
}}
.stat-card .stat-takeaway {{
    font-size: .83rem;
    color: {T['ink2']};
    line-height: 1.45;
}}

/* ---- Onglets en pilules Alignly (Sage Green actif, gris doux inactif) ---- */
[data-testid="stTabs"] [role="tablist"] {{
    gap: 8px;
    border-bottom: none !important;
    padding-bottom: 6px;
}}
[data-testid="stTab"] {{
    background: {T['card']} !important;
    border-radius: 999px !important;
    padding: 7px 18px !important;
    margin-right: 4px !important;
    border: 1px solid {T['border']} !important;
    transition: all .16s ease !important;
}}
[data-testid="stTab"]:hover {{
    background: {T['petrol_soft']} !important;
}}
[data-testid="stTab"][aria-selected="true"] {{
    background: {T['sage']} !important;
    border-color: {T['sage']} !important;
}}
[data-testid="stTab"][aria-selected="true"],
[data-testid="stTab"][aria-selected="true"] * {{
    color: #ffffff !important;
}}
[data-testid="stTab"] > div:last-child:empty {{
    display: none;
}}
[data-testid="stTab"] p {{
    font-size: .88rem;
    font-weight: 600;
}}
</style>
""")


def bento_header(eyebrow: str, title: str, symbol: str = "›") -> None:
    """En-tête harmonisé pour chaque carte Bento (style Alignly : sous-titre gris, titre, pastille ronde)."""
    st.html(
        f'<div class="bento-head">'
        f'<div><div class="bento-eyebrow">{eyebrow}</div><div class="bento-title">{title}</div></div>'
        f'<span class="bento-arrow">{symbol}</span>'
        f'</div>'
    )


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
        height=height, font=dict(family=FONT, size=12, color=T["ink"]), separators=", ",
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        margin=dict(l=6, r=14, t=6, b=6), showlegend=False,
        hoverlabel=dict(bgcolor=T["card_inner"], bordercolor=T["axis"], font=dict(family=FONT, size=12, color=T["ink"])),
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
    color_list = colors if isinstance(colors, list) else [colors] * len(values)
    fig = go.Figure(go.Bar(
        x=values, y=labels, orientation="h", marker=dict(color=color_list, cornerradius=8),
        text=texts, textposition="auto", insidetextanchor="end", cliponaxis=False, constraintext="none",
        insidetextfont=dict(size=11.5, color=["#ffffff" if c in (T["petrol"], T["sage"], T["accent"]) else T["ink"]
                                              for c in color_list]),
        outsidetextfont=dict(color=T["ink"], size=11.5),
        hovertext=hovers, hoverinfo="text",
    ))
    style(fig, height, bargap=0.28)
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

    scope = "Offres LinkedIn <b>Entry level · Full-time</b> aux États-Unis · comptage en offres distinctes"
    date_pill = "04/12/2023 – 21/04/2024"
    if df_trend is not None and len(df_trend):
        start = pd.to_datetime(df_trend["semaine"].min())
        end = pd.to_datetime(df_trend["semaine"].max()) + timedelta(days=6)
        recent = df_trend[pd.to_datetime(df_trend["semaine"]) >= end - timedelta(days=27)]["nb_offres_juniors_ft"].sum()
        share_recent = recent / max(df_trend["nb_offres_juniors_ft"].sum(), 1) * 100
        scope += f" ({pct(share_recent, 0)} publiées sur les 4 dernières semaines)"
        date_pill = f"{start:%d/%m/%Y} – {end:%d/%m/%Y}"

    # ---- En-tête éditorial façon Alignly ("Portal > Dashboard" + Titre + Pilules à droite) ----
    st.html(
        '<div class="alignly-header">'
        '<div>'
        '<div class="alignly-breadcrumb">Lakehouse HDFS & Delta Lake <span>›</span> <b>Dashboard</b></div>'
        '<h1 class="alignly-title">Où trouver un premier emploi à temps plein ?</h1>'
        f'<p class="alignly-sub">{scope}</p>'
        '</div>'
        '<div class="alignly-pills">'
        f'<span class="pill-gray">📅 {date_pill}</span>'
        '<span class="pill-gray">50 États + D.C. · 286 secteurs</span>'
        '<span class="pill-sage">✦ 29 399 offres juniors FT</span>'
        '</div>'
        '</div>'
    )

    # ---- Barre de contrôle Bento (Secteur + Segment K-Means + Métrique + Export CSV) ----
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

    if choice == ALL_SECTORS:
        med_sal = float(known["salaire_median_usd"].dropna().median()) if known["salaire_median_usd"].notna().any() else US_MEDIAN_SALARY_REF
    else:
        row_p = df_pareto[df_pareto["industry_name"] == choice]
        med_sal = float(row_p["salaire_median_usd"].iloc[0]) if len(row_p) and pd.notna(row_p["salaire_median_usd"].iloc[0]) else (
            float(known["salaire_median_usd"].dropna().median()) if known["salaire_median_usd"].notna().any() else float("nan")
        )
    sal_diff_pct = ((med_sal - US_MEDIAN_SALARY_REF) / US_MEDIAN_SALARY_REF * 100) if pd.notna(med_sal) else 0.0
    sal_badge = "Réf. US" if choice == ALL_SECTORS or pd.isna(med_sal) else f"{'+' if sal_diff_pct >= 0 else ''}{pct(sal_diff_pct, 0)}"

    def kpi(key, icon_txt, label, value_num, display_val, sub, badge_text="", variant=""):
        cls = f"kpi {variant}".strip()
        b_cls = "badge badge-soft" if variant == "soft-badge" else "badge"
        badge_html = f'<span class="{b_cls}">{badge_text}</span>' if badge_text else ""
        return (
            f'<div class="{cls}" data-kpi="{key}" data-value="{value_num}">'
            f'<div class="kpi-top">'
            f'<div class="kpi-left"><span class="kpi-icon">{icon_txt}</span><span class="lbl">{label}</span></div>'
            f'{badge_html}</div>'
            f'<div class="val">{display_val}</div>'
            f'<div class="sub">{sub}</div></div>'
        )

    # ---- Grille de 5 cartes KPI strictement alignées (la 5e en Deep Petrol signature Alignly) ----
    st.html(
        '<div class="kpi-grid">'
        + kpi("total", "✦", "Offres juniors", total, fmt(total),
              "Temps plein · offres distinctes" if seg_choice == ALL_SEGMENTS else f"Segment : {seg_choice.split(' (')[0]}",
              "Entry · FT")
        + kpi("located", "◎", "Localisées", located, fmt(located),
              f"{pct(located / total * 100 if total else 0)} rattachées à un État US",
              pct(located / total * 100 if total else 0, 0))
        + kpi("unknown", "◌", "Sans État", unknown, fmt(unknown),
              f"{pct(unknown / total_sector * 100 if total_sector else 0)} · ex. « United States »",
              "Isolé NA", "soft-badge")
        + kpi("zones", "⊞", "Zones actives", zones, f"{fmt(zones)} / {zone_denom}",
              "États couverts (50 + D.C.)",
              pct(zones / max(zone_denom, 1) * 100, 0))
        + kpi("salary", "$", "Salaire médian", int(round(med_sal)) if pd.notna(med_sal) else 0, money(med_sal),
              "Médiane annuelle (réf. 55 110 $)",
              sal_badge, "kpi-petrol")
        + "</div>"
    )

    # ---- Bandeau Podium des 3 premiers États (Style "Salaries & Incentive" d'Alignly avec pilule "• Leader") ----
    top3 = known[known["nb_offres"] > 0].sort_values(["nb_offres", "state_name"], ascending=[False, True]).head(3)
    if len(top3):
        podium_items = []
        for idx, r in enumerate(top3.itertuples(), start=1):
            share_s = pct(r.nb_offres / located * 100 if located else 0)
            podium_items.append(
                f'<div class="podium-item">'
                f'<div class="podium-left">'
                f'<div class="podium-rank">0{idx}</div>'
                f'<div>'
                f'<div class="podium-title">{r.state_name} ({r.state_code})</div>'
                f'<div class="podium-meta">{fmt(r.nb_offres)} offres · Médiane {money(r.salaire_median_usd)}</div>'
                f'</div></div>'
                f'<span class="status-pill"><span class="status-dot"></span>{share_s}</span>'
                f'</div>'
            )
        st.html('<div class="podium-strip">' + "".join(podium_items) + "</div>")

    # ---- Carte + classement des États (Cartes Bento jumelles) ----
    by_salary = map_metric == "Salaire médian ($/an)"
    col_map, col_rank = st.columns([3, 2], gap="medium")
    with col_map, st.container(border=True, key="card_map"):
        bento_header(
            "Cartographie nationale · 50 États + D.C.",
            "Répartition par État" if not by_salary else "Salaire médian junior par État ($/an)",
        )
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
            marker_line_color=T["card"], marker_line_width=1.2, hovertext=hover, hoverinfo="text",
            colorbar=dict(title=dict(text=cbar_title, font=dict(color=T["ink2"], size=11)), thickness=10, len=0.70,
                          outlinewidth=0, tickfont=dict(color=T["ink2"], size=11), x=1.0),
        ))
        style(fig, 460, geo=dict(scope="usa", bgcolor="rgba(0,0,0,0)", showlakes=False, landcolor=T["land"],
                                 subunitcolor=T["card"], showland=True))
        fig.update_layout(dragmode=False)
        show(fig, "map")
        st.caption("Survolez un État pour inspecter son volume d'offres, sa part nationale (%) et son salaire médian.")
        sql_box(SQL_MAP, "map")

    with col_rank, st.container(border=True, key="card_rank"):
        if by_salary:
            bento_header("Classement salarial · Médiane annuelle", "Top 12 des États")
            top = known[known["salaire_median_usd"].notna()].sort_values(
                ["salaire_median_usd", "nb_offres"], ascending=[False, False]
            ).head(12)
            bar_vals = top["salaire_median_usd"].tolist()
            bar_texts = [f"{money(r.salaire_median_usd)} · {fmt(r.nb_offres)} off." for r in top.itertuples()]
            bar_colors = [T["sage"] if i == 0 else T["petrol"] for i in range(len(top))]
        else:
            bento_header("Classement volumétrique · Offres localisées", "Top 12 des États")
            top = known.sort_values(["nb_offres", "state_name"], ascending=[False, True]).head(12)
            bar_vals = top["nb_offres"].tolist()
            bar_texts = [f"{fmt(v)} · {pct(v / located * 100 if located else 0)}" for v in top["nb_offres"]]
            bar_colors = [T["sage"] if i == 0 else T["petrol"] for i in range(len(top))]

        fig = hbar(
            top["state_name"].tolist(),
            bar_vals,
            bar_texts,
            [f"<b>{r.state_name}</b><br>{fmt(r.nb_offres)} offres ({pct(r.nb_offres / located * 100 if located else 0)})"
             f"<br>Salaire médian : {money(r.salaire_median_usd)}"
             for r in top.itertuples()],
            bar_colors,
            460,
        )
        show(fig, "states")
        st.caption("Le leader est mis en avant en vert sauge. Part (%) rapportée aux offres localisées du filtre actif.")
        sql_box(SQL_TOP_STATES, "states")

    # ==========================================================================
    st.header("Secteurs d'activité & spécialisation des États")
    col_sec, col_dom = st.columns([1, 1], gap="medium")
    with col_sec, st.container(border=True, key="card_sectors"):
        bento_header("Analyse de Pareto · 286 secteurs LinkedIn", "Les 15 secteurs qui recrutent le plus")
        top_s = df_pareto.sort_values(["rang", "industry_name"]).head(15)
        if choice != ALL_SECTORS and choice not in top_s["industry_name"].values:
            top_s = pd.concat([top_s, df_pareto[df_pareto["industry_name"] == choice]])
        colors = [
            T["sage"] if (choice != ALL_SECTORS and s == choice) or (choice == ALL_SECTORS and idx == 0)
            else (T["petrol"] if choice == ALL_SECTORS else T["muted"])
            for idx, s in enumerate(top_s["industry_name"])
        ]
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
            540,
        )
        show(fig, "sectors")
        n_80 = int((df_pareto["pareto_cumul_pct"] <= 80).sum()) + 1
        st.html(
            f'<p class="note"><b>Concentration de Pareto (80/20) :</b> <b>{n_80} secteurs sur {len(df_pareto)}</b> '
            f'totalisent 80 % des affectations. Une offre pouvant relever de <b>jusqu\'à 3 secteurs</b>, '
            'les parts individuelles se recouvrent ; « Tous secteurs » compte chaque offre une seule fois.</p>'
        )
        sql_box(SQL_PARETO, "pareto")

    with col_dom, st.container(border=True, key="card_dominant"):
        bento_header("Spécialisation territoriale · Rang #1 par État", "Secteur dominant par État")
        dom = df_map[(df_map["rang_secteur_dans_etat"] == 1) & (df_map["state_code"] != "NA")].copy()
        tot_state = df_map[(df_map["industry_name"] == ALL_SECTORS)][["state_code", "nb_offres", "salaire_median_usd"]].rename(
            columns={"nb_offres": "total_etat", "salaire_median_usd": "salaire_etat"}
        )
        dom = dom.merge(tot_state, on="state_code", how="left")
        dom["part"] = (dom["nb_offres"] / dom["total_etat"] * 100).round(1)
        search_q = st.text_input(
            "Filtrer un État ou un secteur dominant",
            value="",
            placeholder="🔍 Rechercher un État ou un secteur (ex. Texas, California, Hospitals, Retail)…",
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
            table, hide_index=True, width="stretch", height=500,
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
        st.caption("Trié par volume total d'offres juniors de l'État. Cliquez sur un en-tête de colonne pour trier.")
        sql_box(SQL_DOMINANT, "dominant")

    # ==========================================================================
    st.header("Analyses complémentaires")
    tab_trend, tab_quality, tab_seg = st.tabs([
        "Tendance hebdomadaire",
        "Fiabilité du rattachement",
        "Segmentation des États (K-Means)",
    ])
    with tab_trend:
        if df_trend is None:
            st.info("Table Gold de tendance absente (J3 §3).")
        else:
            with st.container(border=True, key="card_trend"):
                bento_header("Dynamique temporelle · LAG & Moyenne glissante 3 semaines", "Publications hebdomadaires d'offres juniors")
                d = df_trend.copy()
                d["semaine"] = pd.to_datetime(d["semaine"])
                fig = go.Figure()
                fig.add_trace(go.Bar(
                    x=d["semaine"], y=d["nb_offres_juniors_ft"], name="Offres juniors (hebdo)",
                    marker=dict(color=T["petrol"], cornerradius=6),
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
                        line=dict(color=T["sage"], width=3),
                        marker=dict(size=7, color=T["sage"]),
                        hoverinfo="skip",
                    ))
                style(fig, 340, bargap=0.28, showlegend=True,
                      legend=dict(orientation="h", y=1.12, x=0, font=dict(color=T["ink"], size=12)))
                fig.update_xaxes(showgrid=False, tickformat="%d/%m/%y", title_text="Semaine de publication")
                fig.update_yaxes(title_text="Offres juniors", tickfont=dict(color=T["ink2"]))
                show(fig, "trend")
                last = d.iloc[-1]
                st.html(
                    f'<p class="note">Le dataset est un <b>instantané</b> : les offres se concentrent sur les dernières semaines '
                    f'collectées (semaine du <b>{last.semaine:%d/%m/%Y}</b> : <b>{fmt(last.nb_offres_juniors_ft)} offres</b>). '
                    f'La part des juniors reste stable autour de <b>{pct(d.tail(4)["part_juniors_pct"].mean(), 0)}</b> des offres à temps plein.</p>'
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
                "non_identifie": "4. Non identifié (« United States »)",
            }
            by_src = q.groupby("state_source", as_index=False)["nb_offres"].sum()
            by_src["ordre"] = by_src["state_source"].map({k: i for i, k in enumerate(labels)})
            by_src = by_src.sort_values("ordre")
            tot = by_src["nb_offres"].sum()
            colq, colm = st.columns([3, 2], gap="medium")
            with colq, st.container(border=True, key="card_quality"):
                bento_header("Traçabilité de la règle d'extraction · state_source", "Méthode de rattachement à un État")
                fig = hbar(
                    [labels.get(s, s) for s in by_src["state_source"]],
                    by_src["nb_offres"].tolist(),
                    [f"{fmt(v)} · {pct(v / tot * 100)}" for v in by_src["nb_offres"]],
                    [f"<b>{labels.get(s, s)}</b><br>{fmt(v)} offres ({pct(v / tot * 100)})"
                     for s, v in zip(by_src["state_source"], by_src["nb_offres"])],
                    [T["muted"] if s == "non_identifie" else (T["sage"] if s == "location_code" else T["petrol"])
                     for s in by_src["state_source"]],
                    240,
                )
                show(fig, "quality")
                sql_box(SQL_QUALITY, "quality")
            with colm:
                comp = int(q[q["state_check"] != "non_comparable"]["nb_offres"].sum())
                conc = int(q[q["state_check"] == "concordant"]["nb_offres"].sum())
                st.html(
                    f'<div class="kpi kpi-petrol" data-kpi="concordance" style="min-height: 220px;">'
                    f'<div class="kpi-top">'
                    f'<div class="kpi-left"><span class="kpi-icon">✓</span><span class="lbl">Audit croisé Localisation = FIPS</span></div>'
                    f'<span class="badge">Concordant</span></div>'
                    f'<div class="val" style="font-size: 2.8rem;">{pct(conc / comp * 100 if comp else 0, 0)}</div>'
                    f'<div class="sub">{fmt(conc)} offres concordantes sur {fmt(comp)} comparables</div></div>'
                )
                st.html(
                    '<p class="note">Lorsque la localisation textuelle et le code comté FIPS sont tous deux renseignés, '
                    'ils désignent le <b>même État dans 100 % des cas</b>.</p>'
                )

    with tab_seg:
        if df_seg is None:
            st.info("Table Gold de segmentation absente (J4 §2).")
        else:
            seg = df_seg.copy()
            seg["ordre"] = seg["segment"].map(lambda s: next((i for i, p in enumerate(seg_order) if s.startswith(p)), 9))
            names = seg.sort_values("ordre")["segment"].drop_duplicates().tolist()

            col_smap, col_sscat = st.columns([3, 2], gap="medium")
            with col_smap, st.container(border=True, key="card_seg_map"):
                bento_header("Clustering non supervisé · StandardScaler + K-Means (k = 4)", "Typologie des 51 marchés juniors")
                fig = go.Figure()
                for i, name in enumerate(names):
                    part = seg[seg["segment"] == name]
                    color = T["ordinal"][min(i, len(T["ordinal"]) - 1)]
                    fig.add_trace(go.Choropleth(
                        locations=part["state_code"], z=[i] * len(part), locationmode="USA-states", name=name,
                        colorscale=[[0, color], [1, color]], showscale=False, showlegend=True,
                        marker_line_color=T["card"], marker_line_width=1.2, hoverinfo="text",
                        hovertext=[
                            f"<b>{r.state_name} ({r.state_code})</b><br>{name}<br>"
                            f"{fmt(r.nb_offres_juniors_ft)} offres juniors · {pct(r.part_juniors_ft_pct)} du temps plein"
                            f"<br>Salaire médian : {money(r.salaire_median_junior_usd)}"
                            for r in part.itertuples()
                        ],
                    ))
                style(fig, 420, geo=dict(scope="usa", bgcolor="rgba(0,0,0,0)", showlakes=False, landcolor=T["land"],
                                         subunitcolor=T["card"]),
                      showlegend=True, legend=dict(orientation="h", y=-0.03, x=0, font=dict(color=T["ink"], size=11)))
                fig.update_layout(dragmode=False)
                show(fig, "segments")

            with col_sscat, st.container(border=True, key="card_seg_scatter"):
                bento_header("Corrélation de Spearman : ρ = 0,20 (p = 0,20)", "Volume vs Salaire médian par État")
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
                        marker=dict(size=11, color=color, opacity=0.9, line=dict(width=1, color=T["card_inner"])),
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
        '<div class="alignly-header">'
        '<div>'
        '<div class="alignly-breadcrumb">Lakehouse HDFS & Delta Lake <span>›</span> <b>Méthodologie</b></div>'
        '<h1 class="alignly-title">Architecture Médaillon & Rigueur Statistique</h1>'
        '<p class="alignly-sub">Traçabilité complète du pipeline distribué (Bronze → Silver → Gold), des requêtes Spark SQL '
        'et des 4 tests d\'hypothèses non-paramétriques.</p>'
        '</div>'
        '<div class="alignly-pills">'
        '<span class="pill-gray">HDFS 3.5 · Blocs 16 Mo (Répl. 2)</span>'
        '<span class="pill-gray">PySpark 4.2 · Delta Lake 4.4</span>'
        '<span class="pill-sage">✦ 5 tables Gold actives</span>'
        '</div>'
        '</div>'
    )

    st.html(
        '<div class="arch-flow">'
        '<div class="arch-step">'
        '<div><div class="arch-step-head"><span class="step-tag">Jour 1 · Couche Bronze</span><span class="step-badge">01</span></div>'
        '<div class="step-title">HDFS & Ingestion Delta</div>'
        '<p class="step-desc">Découpage en blocs HDFS de 16 Mo sur 3 DataNodes. Lecture CSV <code>multiLine=true</code> '
        'préservant les <b>123 849 offres</b> sans cassure de lignes + colonnes de lignage.</p></div></div>'
        '<div class="arch-step">'
        '<div><div class="arch-step-head"><span class="step-tag">Jour 2 · Couche Silver</span><span class="step-badge">02</span></div>'
        '<div class="step-title">Jointures Broadcast & ACID</div>'
        '<p class="step-desc">Dédoublonnage, typage fort, <code>BroadcastHashJoin</code> sans explosion N-à-M, '
        'résolution d\'État en 3 niveaux (100 % concordant FIPS), <code>MERGE INTO</code> et Time Travel.</p></div></div>'
        '<div class="arch-step">'
        '<div><div class="arch-step-head"><span class="step-tag">Jour 3 · Couche Gold</span><span class="step-badge">03</span></div>'
        '<div class="step-title">Spark SQL Avancé & OPTIMIZE</div>'
        '<p class="step-desc">Fenêtrage SQL (<code>DENSE_RANK</code>, Pareto cumulé, <code>ROW_NUMBER</code>, <code>LAG</code>, '
        'moyenne glissante) et indicateurs robustes (<code>PERCENTILE_APPROX</code> médiane & IQR).</p></div></div>'
        '<div class="arch-step">'
        '<div><div class="arch-step-head"><span class="step-tag">Jour 4 · SciPy & Streamlit</span><span class="step-badge">04</span></div>'
        '<div class="step-title">Tests Statistiques & K-Means</div>'
        '<p class="step-desc">Kruskal-Wallis, χ², Mann-Whitney U, Spearman et clustering K-Means (<code>log1p</code> + '
        '<code>StandardScaler</code>, k = 4) exposés à faible latence.</p></div></div>'
        '</div>'
    )

    t_def, t_sql, t_stats, t_arch = st.tabs([
        "Définitions & Périmètre",
        "Requêtes Spark SQL Gold",
        "Tests statistiques & K-Means (J3/J4)",
        "État des tables HDFS & Delta Lake",
    ])
    with t_def:
        with st.container(border=True, key="card_meth_def"):
            bento_header("Règles métier & Nettoyage", "Définitions et périmètre d'analyse")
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
        with st.container(border=True, key="card_meth_sql"):
            bento_header("Couche Gold · Spark SQL 4.2", "Catalogue des requêtes SQL des tables Gold")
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
            '<div class="stat-top"><span class="stat-name">Test #1 · Kruskal-Wallis</span>'
            '<span class="verdict ok"><span class="status-dot"></span>H₀ rejetée · Effet modéré</span></div>'
            '<div class="stat-q">Le salaire annuel junior varie-t-il selon le secteur (Top 5) ?</div>'
            '<div class="stat-metrics">H = 373,3 · p ≈ 1,6×10⁻⁷⁹ · ε² = 0,13</div>'
            '<div class="stat-takeaway">Écart significatif entre secteurs (ex. Retail vs IT/Hospitals), justifiant la comparaison des médianes sectorielles.</div>'
            '</div>'
            '<div class="stat-card">'
            '<div class="stat-top"><span class="stat-name">Test #2 · χ² d\'indépendance</span>'
            '<span class="verdict ok"><span class="status-dot"></span>H₀ rejetée · Effet très faible</span></div>'
            '<div class="stat-q">La part d\'offres juniors dépend-elle de la grande région US ?</div>'
            '<div class="stat-metrics">χ² = 142,6 (ddl = 3) · p ≈ 10⁻³⁰ · V de Cramér = 0,04</div>'
            '<div class="stat-takeaway">Dépendance statistiquement détectable grâce au grand échantillon, mais quasi uniforme en pratique (29 % à 34 %).</div>'
            '</div>'
            '<div class="stat-card">'
            '<div class="stat-top"><span class="stat-name">Test #3 · Mann-Whitney U</span>'
            '<span class="verdict ok"><span class="status-dot"></span>H₀ rejetée · Effet moyen</span></div>'
            '<div class="stat-q">Le télétravail rémunère-t-il mieux les profils juniors ?</div>'
            '<div class="stat-metrics">Médiane Remote : 79 500 $ vs Sur site : 54 080 $ · p ≈ 4,7×10⁻⁴³ · |r| = 0,37</div>'
            '<div class="stat-takeaway">Les offres juniors éligibles au télétravail (concentrées dans la Tech/Finance) offrent +47 % sur la médiane salariale.</div>'
            '</div>'
            '<div class="stat-card">'
            '<div class="stat-top"><span class="stat-name">Test #4 · Corrélation de Spearman</span>'
            '<span class="verdict neutral">● H₀ non rejetée (p = 0,20)</span></div>'
            '<div class="stat-q">Les États ayant le plus d\'offres juniors paient-ils mieux ?</div>'
            '<div class="stat-metrics">ρ = +0,20 · p = 0,20 (sur 44 États ayant ≥ 20 salaires)</div>'
            '<div class="stat-takeaway">Absence de lien monotone significatif : un grand volume d\'offres (ex. Texas, Floride) n\'implique pas un salaire médian supérieur.</div>'
            '</div>'
            '</div>'
        )
        with st.container(border=True, key="card_meth_skew"):
            bento_header("Justification des estimateurs robustes · Jour 3 §1", "Asymétrie (Skewness) : Médiane & IQR vs Moyenne")
            st.markdown("""
| Variable analysée | Effectif ($n$) | Skewness | Moyenne | Médiane (P50) | Conclusion statistique |
|---|---|---|---|---|---|
| **Offres juniors par État** | 51 zones | **+2,07** | 546 offres | **344 offres** | Forte asymétrie droite tirée par TX, CA, FL, NY |
| **Offres juniors par secteur** | 286 secteurs | **+8,89** | 124 offres | **11 offres** | Ultra-concentration de Pareto sur le Top 15 |
| **Salaire annuel junior ($)** | 7 197 offres | **+2,54** | 67 594 $ | **55 110 $** | Moyenne gonflée de +22,6 % par la queue haute |
""")
    with t_arch:
        with st.container(border=True, key="card_meth_arch"):
            bento_header("Inspection en direct sur HDFS · DESCRIBE DETAIL", "Inventaire des tables Delta Lake de la couche Gold")
            try:
                st.dataframe(delta_details(), hide_index=True, width="stretch", column_config={
                    "Taille (Ko)": st.column_config.NumberColumn(format="%.1f"),
                    "Dernière écriture": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm"),
                })
                st.caption("Métadonnées interrogées en direct via `DESCRIBE DETAIL` et `DESCRIBE HISTORY` sur `/lakehouse/gold/*`.")
            except Exception as exc:
                st.info(f"Détails Delta indisponibles ({exc.__class__.__name__}).")


nav = st.navigation(
    [st.Page(page_overview, title="Dashboard", icon=":material/space_dashboard:", default=True),
     st.Page(page_method, title="Méthodologie", icon=":material/menu_book:")],
    position="top",
)
nav.run()
