"""Dashboard Streamlit — offres LinkedIn juniors à temps plein (couche Gold, HDFS + Delta Lake).

Le dashboard ne lit QUE des tables pré-calculées de /lakehouse/gold/ (consigne J4).
"""
from datetime import timedelta

import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from pyspark.sql import SparkSession

st.set_page_config(page_title="Offres juniors · LinkedIn", page_icon=":material/map:", layout="wide")

GOLD = "/lakehouse/gold"
GOLD_MAP = f"{GOLD}/junior_ft_state_industry"
GOLD_PARETO = f"{GOLD}/junior_ft_industry_pareto"
GOLD_TREND = f"{GOLD}/junior_ft_weekly_trend"
GOLD_QUALITY = f"{GOLD}/junior_ft_state_quality"
GOLD_SEGMENTS = f"{GOLD}/state_junior_segments"
GOLD_TABLES = [GOLD_MAP, GOLD_PARETO, GOLD_TREND, GOLD_QUALITY, GOLD_SEGMENTS]
ALL_SECTORS = "Tous secteurs"
N_ZONES = 51  # 50 États + District of Columbia

# ==============================================================================
# Thème : palette de référence (validée CVD), déclinée en clair et en sombre
# ==============================================================================
THEMES = {
    "light": dict(
        surface="#ffffff", plane="#f9f9f9", ink="#191919", ink2="#666666", grid="#e7e7e7",
        axis="#c2c2c2", border="rgba(11,11,11,0.10)", accent="#257de0", muted="#c2c2c2",
        land="#efefef", aqua="#00b894",
        seq=["#cce3fd", "#9dc8f7", "#6aabf1", "#338ced", "#2370cd", "#1757ac", "#0e3d7e"],
        ordinal=["#84b9f3", "#338ced", "#1b64be", "#0e3d7e"],
    ),
    "dark": dict(
        surface="#191919", plane="#0b0b0b", ink="#efefef", ink2="#9c9c9c", grid="#303030",
        axis="#474747", border="rgba(255,255,255,0.10)", accent="#338ced", muted="#474747",
        land="#2a2a2a", aqua="#00a888",
        seq=["#0e3d7e", "#0f4a96", "#1757ac", "#2370cd", "#338ced", "#6aabf1", "#b6d5f8"],
        ordinal=["#9dc8f7", "#519ced", "#2370cd", "#0f4a96"],
    ),
}
try:
    MODE = "dark" if st.context.theme.type == "dark" else "light"
except Exception:  # contexte sans navigateur (tests)
    MODE = "light"
T = THEMES[MODE]
FONT = "Inter, 'Segoe UI', system-ui, -apple-system, sans-serif"
# Teintes décoratives (créneaux catégoriels de la palette) : identité visuelle des cartes, jamais pour le texte
TONES = {
    "light": {"blue": "#257de0", "aqua": "#00b894", "orange": "#f47230", "violet": "#6a4ce2"},
    "dark": {"blue": "#338ced", "aqua": "#00a888", "orange": "#e76624", "violet": "#9887ef"},
}[MODE]
if MODE == "light":
    HERO_BG = "linear-gradient(120deg, #0e3d7e 0%, #1b64be 45%, #257de0 70%, #00b894 130%)"
    APP_BG = ("radial-gradient(1200px 500px at 85% -10%, rgba(0,184,148,.10), transparent 60%),"
              "radial-gradient(1000px 500px at -10% 0%, rgba(37,125,224,.12), transparent 55%), #f6f8fc")
    CARD_SHADOW = "0 1px 2px rgba(14,61,126,.06), 0 8px 24px rgba(14,61,126,.07)"
else:
    HERO_BG = "linear-gradient(120deg, #0b2c5c 0%, #1757ac 50%, #2370cd 75%, #00a888 135%)"
    APP_BG = ("radial-gradient(1200px 500px at 85% -10%, rgba(0,168,136,.12), transparent 60%),"
              "radial-gradient(1000px 500px at -10% 0%, rgba(51,140,237,.16), transparent 55%), #0e1117")
    CARD_SHADOW = "0 1px 2px rgba(0,0,0,.4), 0 8px 24px rgba(0,0,0,.35)"


def rgba(hex_color: str, alpha: float) -> str:
    h = hex_color.lstrip("#")
    return f"rgba({int(h[0:2], 16)},{int(h[2:4], 16)},{int(h[4:6], 16)},{alpha})"


TONE_CSS = "\n".join(
    f".kpi.t-{name} {{ border-top: 4px solid {c}; background: linear-gradient(180deg, {rgba(c, .10)} 0%, {T['surface']} 70%); }}\n"
    f".kpi.t-{name} .lbl {{ color: {c}; }}\n"
    f".kpi.t-{name} .dot {{ background: {c}; box-shadow: 0 0 0 4px {rgba(c, .18)}; }}"
    for name, c in TONES.items()
)

st.html(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&display=swap');
.stApp, .stMarkdown, .stCaption, h1, h2, h3, h4, label, button, input {{ font-family: {FONT}; }}
.block-container {{ max-width: 1360px; padding-top: 4.2rem; padding-bottom: 3rem; }}
h1 {{ font-size: 1.85rem !important; font-weight: 700 !important; letter-spacing: -0.01em; margin-bottom: .1rem !important; }}
h2 {{ font-size: 1.3rem !important; font-weight: 650 !important; margin-top: 1.6rem !important; }}
h3 {{ font-size: 1.02rem !important; font-weight: 600 !important; color: {T['ink']}; }}
.scope {{ color: {T['ink2']}; font-size: .92rem; margin: 0 0 1rem 0; line-height: 1.5; }}
.scope b {{ color: {T['ink']}; font-weight: 600; }}
/* ---- Fond de page : léger halo bleu / aqua ---- */
.stApp {{ background: {APP_BG}; background-attachment: fixed; }}
[data-testid="stHeader"] {{ background: transparent; }}

/* ---- Bandeau d'en-tête ---- */
.hero {{ background: {HERO_BG}; border-radius: 20px; padding: 26px 30px 22px; margin: 0 0 18px 0;
         box-shadow: 0 10px 30px rgba(14,61,126,.25); position: relative; overflow: hidden; }}
.hero::after {{ content: ""; position: absolute; right: -60px; top: -80px; width: 260px; height: 260px; border-radius: 50%;
                background: radial-gradient(circle, rgba(255,255,255,.18), transparent 70%); }}
.hero .eyebrow {{ display: inline-block; color: #ffffff; background: rgba(255,255,255,.16); border: 1px solid rgba(255,255,255,.25);
                  font-size: .75rem; font-weight: 600; letter-spacing: .06em; text-transform: uppercase;
                  padding: 3px 10px; border-radius: 999px; margin-bottom: 10px; }}
.hero h1 {{ color: #ffffff !important; margin: 0 0 6px 0 !important; padding: 0 !important; }}
.hero .scope {{ color: rgba(255,255,255,.85); margin: 0; }}
.hero .scope b {{ color: #ffffff; }}

/* ---- Titres de section avec barre dégradée ---- */
h2 {{ display: flex; align-items: center; gap: 10px; }}
h2::before {{ content: ""; width: 6px; height: 1.2em; border-radius: 3px;
              background: linear-gradient(180deg, {TONES['blue']}, {TONES['aqua']}); flex: none; }}

/* ---- Cartes KPI colorées ---- */
.kpi-grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(210px, 1fr)); gap: 16px; margin: .4rem 0 1.4rem 0; }}
.kpi {{ background: {T['surface']}; border: 1px solid {T['border']}; border-radius: 16px; padding: 16px 18px; min-width: 0;
        box-shadow: {CARD_SHADOW}; transition: transform .15s ease, box-shadow .15s ease; }}
.kpi:hover {{ transform: translateY(-2px); }}
.kpi .lbl {{ color: {T['ink2']}; font-size: .78rem; font-weight: 700; text-transform: uppercase; letter-spacing: .06em;
             display: flex; align-items: center; gap: 8px; }}
.kpi .dot {{ width: 8px; height: 8px; border-radius: 50%; background: {T['accent']}; flex: none; }}
.kpi .val {{ color: {T['ink']}; font-size: 2.1rem; font-weight: 700; line-height: 1.15; margin-top: 8px;
             font-variant-numeric: tabular-nums; white-space: nowrap; }}
.kpi .sub {{ color: {T['ink2']}; font-size: .85rem; margin-top: 2px; }}
{TONE_CSS}

/* ---- Graphiques posés sur des cartes ---- */
[class*="st-key-card"] {{ background: {T['surface']}; border-radius: 18px !important; box-shadow: {CARD_SHADOW};
                          border: 1px solid {T['border']} !important; padding: 14px 16px 8px; }}
.note {{ color: {T['ink2']}; font-size: .85rem; background: {rgba(TONES['blue'], .07)}; border-left: 3px solid {TONES['blue']};
         border-radius: 0 10px 10px 0; padding: 8px 12px; margin: .2rem 0 .8rem 0; }}
[data-testid="stDataFrame"] {{ border-radius: 12px; overflow: hidden; }}

/* ---- Onglets en pilules + accent de la palette (au lieu du rouge Streamlit) ---- */
[data-testid="stTab"] {{ border-radius: 999px; padding: 4px 14px !important; margin-right: 6px; transition: background .15s ease; }}
[data-testid="stTab"]:hover {{ background: {rgba(TONES['blue'], .08)}; }}
[data-testid="stTab"][aria-selected="true"] {{ background: {rgba(TONES['blue'], .14)}; }}
[data-testid="stTab"][aria-selected="true"], [data-testid="stTab"][aria-selected="true"] * {{ color: {T['accent']} !important; }}
[data-testid="stTab"] > div:last-child:empty {{ display: none; }}
[data-testid="stTab"] p {{ font-size: .95rem; font-weight: 600; }}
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
        x=values, y=labels, orientation="h", marker=dict(color=colors, cornerradius=4),
        text=texts, textposition="auto", insidetextanchor="end", cliponaxis=False, constraintext="none",
        insidetextfont=dict(size=12, color=["#ffffff" if c == T["accent"] else T["ink"]
                                            for c in (colors if isinstance(colors, list) else [colors] * len(values))]),
        outsidetextfont=dict(color=T["ink"], size=12),
        hovertext=hovers, hoverinfo="text",
    ))
    style(fig, height, bargap=0.28)
    fig.update_xaxes(showgrid=False, showticklabels=False, range=[0, max(values) * 1.32 if len(values) else 1])
    fig.update_yaxes(autorange="reversed", showgrid=False, ticks="", ticklabelstandoff=6)
    return fig


def load_or_stop():
    try:
        return load_gold_table(GOLD_MAP), load_gold_table(GOLD_PARETO)
    except Exception as exc:
        st.error(f"Tables Gold introuvables ({exc.__class__.__name__}). Exécutez les notebooks J1 à J3 puis rechargez.")
        st.stop()


# ==============================================================================
# Page 1 — Vue d'ensemble
# ==============================================================================
def page_overview():
    df_map, df_pareto = load_or_stop()
    try:
        df_trend = load_gold_table(GOLD_TREND).sort_values("semaine")
    except Exception:
        df_trend = None

    scope ="Offres LinkedIn <b>Entry level</b> · <b>Full-time</b> aux États-Unis · comptage en offres distinctes"
    if df_trend is not None and len(df_trend):
        start = pd.to_datetime(df_trend["semaine"].min())
        end = pd.to_datetime(df_trend["semaine"].max()) + timedelta(days=6)
        recent = df_trend[pd.to_datetime(df_trend["semaine"]) >= end - timedelta(days=27)]["nb_offres_juniors_ft"].sum()
        share_recent = recent / max(df_trend["nb_offres_juniors_ft"].sum(), 1) * 100
        scope += (f" · publiées du <b>{start:%d/%m/%Y}</b> au <b>{end:%d/%m/%Y}</b>"
                  f" ({pct(share_recent, 0)} sur les 4 dernières semaines)")
    st.html('<div class="hero"><span class="eyebrow">Data Lakehouse · HDFS + Delta Lake</span>'
            f'<h1>Où trouver un premier emploi à temps plein ?</h1><p class="scope">{scope}</p></div>')

    # ---- Filtre secteur (visible, en tête de page) ----
    sector_counts = df_pareto.set_index("industry_name")["nb_offres"]
    sectors = df_pareto.sort_values(["nb_offres", "industry_name"], ascending=[False, True])["industry_name"].tolist()
    c_filter, _ = st.columns([2, 3])
    with c_filter:
        choice = st.selectbox(
            "Secteur d'activité", [ALL_SECTORS] + sectors, key="sector",
            format_func=lambda s: s if s == ALL_SECTORS else f"{s}  ({fmt(sector_counts[s])})",
            help="Filtre la carte, les indicateurs et le classement des États.",
        )

    sel = df_map[df_map["industry_name"] == choice]
    known = sel[sel["state_code"] != "NA"]
    total = int(sel["nb_offres"].sum())
    unknown = int(sel.loc[sel["state_code"] == "NA", "nb_offres"].sum())
    located = total - unknown
    zones = int((known["nb_offres"] > 0).sum())

    def kpi(key, label, value, sub, tone):
        return (f'<div class="kpi t-{tone}" data-kpi="{key}" data-value="{value}">'
                f'<div class="lbl"><span class="dot"></span>{label}</div><div class="val">{fmt(value)}</div>'
                f'<div class="sub">{sub}</div></div>')

    st.html('<div class="kpi-grid">'
            + kpi("total", "Offres juniors", total, "temps plein, distinctes", "blue")
            + kpi("located", "Localisées", located, f"{pct(located / total * 100 if total else 0)} rattachées à un État", "aqua")
            + kpi("unknown", "Sans État identifié", unknown, f"{pct(unknown / total * 100 if total else 0)} · ex. « United States »", "orange")
            + kpi("zones", "Zones couvertes", zones, f"sur {N_ZONES} (50 États + DC)", "violet")
            + "</div>")

    # ---- Carte + classement des États ----
    col_map, col_rank = st.columns([3, 2], gap="large")
    with col_map, st.container(border=True, key="card_map"):
        st.subheader("Répartition par État")
        hover = [f"<b>{r.state_name}</b><br>{fmt(r.nb_offres)} offres · {pct(r.nb_offres / located * 100 if located else 0)}"
                 f"<br>Salaire médian : {money(r.salaire_median_usd)}" for r in known.itertuples()]
        fig = go.Figure(go.Choropleth(
            locations=known["state_code"], z=known["nb_offres"], locationmode="USA-states",
            colorscale=[[i / (len(T["seq"]) - 1), c] for i, c in enumerate(T["seq"])],
            marker_line_color=T["surface"], marker_line_width=1, hovertext=hover, hoverinfo="text",
            colorbar=dict(title=dict(text="Offres", font=dict(color=T["ink2"], size=12)), thickness=10, len=0.7,
                          outlinewidth=0, tickfont=dict(color=T["ink2"], size=11), x=1.0),
        ))
        style(fig, 470, geo=dict(scope="usa", bgcolor="rgba(0,0,0,0)", showlakes=False, landcolor=T["land"],
                                 subunitcolor=T["surface"], showland=True))
        fig.update_layout(dragmode=False)
        show(fig, "map")
        st.caption("Gris : aucune offre du secteur dans l'État. Survolez un État pour le détail.")
    with col_rank, st.container(border=True, key="card_rank"):
        st.subheader("Top 12 des États")
        top = known.sort_values(["nb_offres", "state_name"], ascending=[False, True]).head(12)
        fig = hbar(top["state_name"].tolist(), top["nb_offres"].tolist(),
                   [f"{fmt(v)} · {pct(v / located * 100 if located else 0)}" for v in top["nb_offres"]],
                   [f"<b>{r.state_name}</b><br>{fmt(r.nb_offres)} offres<br>Salaire médian : {money(r.salaire_median_usd)}"
                    for r in top.itertuples()],
                   T["accent"], 470)
        show(fig, "states")
        st.caption("Part calculée sur les offres localisées du filtre courant.")

    # ==========================================================================
    st.header("Secteurs")
    col_sec, col_dom = st.columns([1, 1], gap="large")
    with col_sec, st.container(border=True, key="card_sectors"):
        st.subheader("Les 15 secteurs qui recrutent le plus de juniors")
        top_s = df_pareto.sort_values(["rang", "industry_name"]).head(15)
        if choice != ALL_SECTORS and choice not in top_s["industry_name"].values:
            top_s = pd.concat([top_s, df_pareto[df_pareto["industry_name"] == choice]])
        colors = [T["accent"] if choice in (ALL_SECTORS, s) else T["muted"] for s in top_s["industry_name"]]
        fig = hbar(top_s["industry_name"].tolist(), top_s["nb_offres"].tolist(),
                   [f"{fmt(r.nb_offres)} · {pct(r.part_offres_juniors_pct)}" for r in top_s.itertuples()],
                   [f"<b>{r.industry_name}</b><br>Rang {r.rang} · {fmt(r.nb_offres)} offres"
                    f"<br>{pct(r.part_offres_juniors_pct)} des offres juniors<br>Cumul Pareto : {pct(r.pareto_cumul_pct)}"
                    f"<br>Présent dans {r.nb_etats} États<br>Salaire médian : {money(r.salaire_median_usd)}"
                    for r in top_s.itertuples()],
                   colors, 560)
        show(fig, "sectors")
        st.html('<p class="note">Une offre peut relever de <b>jusqu\'à 3 secteurs</b> : elle est comptée dans chacun. '
                "Les parts se recouvrent donc et leur somme dépasse 100 %. « Tous secteurs » compte chaque offre une seule fois.</p>")
    with col_dom, st.container(border=True, key="card_dominant"):
        st.subheader("Secteur dominant par État")
        dom = df_map[(df_map["rang_secteur_dans_etat"] == 1) & (df_map["state_code"] != "NA")]
        tot_state = df_map[(df_map["industry_name"] == ALL_SECTORS)][["state_code", "nb_offres"]].rename(
            columns={"nb_offres": "total_etat"})
        dom = dom.merge(tot_state, on="state_code", how="left")
        dom["part"] = dom["nb_offres"] / dom["total_etat"] * 100
        table = dom.sort_values("total_etat", ascending=False)[["state_name", "industry_name", "nb_offres", "part", "total_etat"]]
        st.dataframe(
            table, hide_index=True, width="stretch", height=560,
            column_config={
                "state_name": st.column_config.TextColumn("État", width=110),
                "industry_name": st.column_config.TextColumn("Secteur dominant", width=185),
                "nb_offres": st.column_config.NumberColumn("Offres", format="localized", width=70,
                                                           help="Offres juniors du secteur dominant dans l'État"),
                "part": st.column_config.NumberColumn("Part", format="%.0f %%", width=60,
                                                      help="Part du secteur dominant dans les offres juniors de l'État"),
                "total_etat": st.column_config.NumberColumn("Total État", format="localized", width=85,
                                                            help="Offres juniors temps plein de l'État, tous secteurs"),
            },
        )
        st.caption("Trié par volume total d'offres juniors de l'État. Cliquez un en-tête pour trier, ou utilisez la recherche du tableau.")

    # ==========================================================================
    st.header("Analyses complémentaires")
    tab_trend, tab_quality, tab_seg = st.tabs(["Tendance hebdomadaire", "Fiabilité du rattachement", "Segmentation des États"])
    with tab_trend:
        if df_trend is None:
            st.info("Table Gold de tendance absente (J3 §3).")
        else:
            d = df_trend.copy()
            d["semaine"] = pd.to_datetime(d["semaine"])
            fig = go.Figure(go.Bar(
                x=d["semaine"], y=d["nb_offres_juniors_ft"], marker=dict(color=T["accent"], cornerradius=4),
                hovertext=[f"<b>Semaine du {r.semaine:%d/%m/%Y}</b><br>{fmt(r.nb_offres_juniors_ft)} offres juniors"
                           f"<br>{pct(r.part_juniors_pct)} des offres temps plein" for r in d.itertuples()],
                hoverinfo="text",
            ))
            style(fig, 340, bargap=0.25)
            fig.update_xaxes(showgrid=False, tickformat="%d/%m/%y", title_text="Semaine de publication")
            fig.update_yaxes(title_text="Offres juniors", tickfont=dict(color=T["ink2"]))
            show(fig, "trend")
            last = d.iloc[-1]
            st.html(f'<p class="note">Le dataset est un <b>instantané</b> : les offres se concentrent sur les dernières semaines '
                    f"collectées (semaine du {last.semaine:%d/%m/%Y} : {fmt(last.nb_offres_juniors_ft)} offres). "
                    f"La part des juniors reste stable, autour de {pct(d.tail(4)['part_juniors_pct'].mean(), 0)} des offres à temps plein.</p>")
    with tab_quality:
        try:
            q = load_gold_table(GOLD_QUALITY)
        except Exception:
            q = None
        if q is None:
            st.info("Table Gold de qualité absente (J3 §4).")
        else:
            labels = {"location_code": "« Ville, ST » dans la localisation", "location_name": "Nom d'État dans la localisation",
                      "fips": "Code comté FIPS", "non_identifie": "Non identifié"}
            by_src = q.groupby("state_source", as_index=False)["nb_offres"].sum()
            by_src["ordre"] = by_src["state_source"].map({k: i for i, k in enumerate(labels)})
            by_src = by_src.sort_values("ordre")
            tot = by_src["nb_offres"].sum()
            colq, colm = st.columns([3, 2], gap="large")
            with colq, st.container(border=True, key="card_quality"):
                st.subheader("Méthode de rattachement à un État")
                fig = hbar([labels.get(s, s) for s in by_src["state_source"]], by_src["nb_offres"].tolist(),
                           [f"{fmt(v)} · {pct(v / tot * 100)}" for v in by_src["nb_offres"]],
                           [f"<b>{labels.get(s, s)}</b><br>{fmt(v)} offres" for s, v in zip(by_src["state_source"], by_src["nb_offres"])],
                           [T["muted"] if s == "non_identifie" else T["accent"] for s in by_src["state_source"]], 230)
                show(fig, "quality")
            with colm:
                comp = q[q["state_check"] != "non_comparable"]["nb_offres"].sum()
                conc = q[q["state_check"] == "concordant"]["nb_offres"].sum()
                st.subheader("Contrôle croisé")
                st.html('<div class="kpi-grid">'
                        f'<div class="kpi t-aqua" data-kpi="concordance"><div class="lbl"><span class="dot"></span>Localisation = FIPS</div>'
                        f'<div class="val">{pct(conc / comp * 100 if comp else 0, 0)}</div>'
                        f'<div class="sub">{fmt(conc)} concordantes sur {fmt(comp)} comparables</div></div></div>')
                st.caption("Le code FIPS n'est renseigné que lorsque la localisation contient déjà l'État : "
                           "il sert de contrôle, pas de source supplémentaire.")
    with tab_seg:
        try:
            seg = load_gold_table(GOLD_SEGMENTS)
        except Exception:
            seg = None
        if seg is None:
            st.info("Table Gold de segmentation absente (J4 §2).")
        else:
            order = ["Grands bassins", "Marchés juniors intermédiaires", "Marchés juniors secondaires", "Marchés juniors de niche"]
            seg["ordre"] = seg["segment"].map(lambda s: next((i for i, p in enumerate(order) if s.startswith(p)), 9))
            names = seg.sort_values("ordre")["segment"].drop_duplicates().tolist()
            fig = go.Figure()
            for i, name in enumerate(names):
                part = seg[seg["segment"] == name]
                color = T["ordinal"][min(i, len(T["ordinal"]) - 1)]
                fig.add_trace(go.Choropleth(
                    locations=part["state_code"], z=[i] * len(part), locationmode="USA-states", name=name,
                    colorscale=[[0, color], [1, color]], showscale=False, showlegend=True,
                    marker_line_color=T["surface"], marker_line_width=1, hoverinfo="text",
                    hovertext=[f"<b>{r.state_name}</b><br>{name}<br>{fmt(r.nb_offres_juniors_ft)} offres juniors · "
                               f"{pct(r.part_juniors_ft_pct)} du temps plein<br>Salaire médian : {money(r.salaire_median_junior_usd)}"
                               for r in part.itertuples()],
                ))
            style(fig, 430, geo=dict(scope="usa", bgcolor="rgba(0,0,0,0)", showlakes=False, landcolor=T["land"],
                                     subunitcolor=T["surface"]),
                  showlegend=True, legend=dict(orientation="h", y=-0.02, x=0, font=dict(color=T["ink"], size=12)))
            fig.update_layout(dragmode=False)
            show(fig, "segments")
            prof = (seg.groupby(["ordre", "segment"], as_index=False)
                    .agg(etats=("state_code", lambda s: ", ".join(sorted(s))), n=("state_code", "size"),
                         offres=("nb_offres_juniors_ft", "median"), part=("part_juniors_ft_pct", "median"),
                         salaire=("salaire_median_junior_usd", "median"))
                    .sort_values("ordre").drop(columns="ordre"))
            st.dataframe(prof, hide_index=True, width="stretch", column_config={
                "segment": "Segment (K-Means, k = 4)", "etats": "États", "n": st.column_config.NumberColumn("Nb"),
                "offres": st.column_config.NumberColumn("Offres juniors (méd.)", format="localized"),
                "part": st.column_config.NumberColumn("Part juniors (méd.)", format="%.1f %%"),
                "salaire": st.column_config.NumberColumn("Salaire médian ($)", format="localized"),
            })


# ==============================================================================
# Page 2 — Méthodologie (soutenance)
# ==============================================================================
def page_method():
    st.html('<div class="hero"><span class="eyebrow">Soutenance</span><h1>Méthodologie</h1>'
            '<p class="scope">Requêtes, choix statistiques et architecture Lakehouse derrière chaque indicateur.</p></div>')

    t_def, t_sql, t_stats, t_arch = st.tabs(["Définitions", "Requêtes SQL Gold", "Justifications statistiques", "HDFS & Delta Lake"])
    with t_def:
        st.markdown("""
**Périmètre** — `formatted_experience_level = 'Entry level'` **et** `formatted_work_type = 'Full-time'`
(dataset Kaggle `arshkon/linkedin-job-postings`, 123 849 offres). Comptage en **offres distinctes** (`COUNT(DISTINCT job_id)`).

**Secteur** — table pont `job_industries` (jusqu'à 3 secteurs par offre) → libellés `mappings/industries`.
Une offre multi-secteurs est comptée dans chaque secteur ; la ligne « Tous secteurs » est calculée à part, une ligne par offre.

**État** — rattachement par ordre de fiabilité, tracé dans `state_source` :
1. suffixe « Ville, **ST** » parmi les 51 codes valides (50 États + DC) ;
2. nom complet d'État dans un segment de la localisation (« Austin, **Texas** Metropolitan Area ») ;
3. préfixe du code comté FIPS ;
4. sinon *non identifié* (« United States », aires métropolitaines sans FIPS…), compté à part plutôt que réparti arbitrairement.

**Offre synthétique** — l'offre `job_id = 9999999999` insérée par le test `MERGE INTO` (J2) est exclue : l'analyse lit la version 0 de la Silver.
""")
    with t_sql:
        st.markdown("**Carte et KPI** — `/lakehouse/gold/junior_ft_state_industry`")
        st.code("""SELECT COALESCE(state_code, 'NA') AS state_code, industry_name,
       COUNT(DISTINCT job_id)                    AS nb_offres,
       PERCENTILE_APPROX(annual_salary_usd, 0.5) AS salaire_median_usd,
       ROW_NUMBER() OVER (PARTITION BY state_code
                          ORDER BY COUNT(DISTINCT job_id) DESC) AS rang_secteur_dans_etat
FROM v_silver                    -- granularité offre × secteur
WHERE is_junior_full_time
GROUP BY state_code, industry_name
UNION ALL                        -- 'Tous secteurs' : une ligne par offre
SELECT COALESCE(state_code, 'NA'), 'Tous secteurs', COUNT(*), PERCENTILE_APPROX(annual_salary_usd, 0.5), NULL
FROM v_junior_jobs GROUP BY state_code""", language="sql")
        st.markdown("**Classement des secteurs (Pareto)** — `/lakehouse/gold/junior_ft_industry_pareto`")
        st.code("""SELECT DENSE_RANK() OVER (ORDER BY nb_offres DESC) AS rang, industry_name, nb_offres,
       ROUND(nb_offres * 100.0 / n_offres_juniors_distinctes, 2) AS part_offres_juniors_pct,
       SUM(nb_offres) OVER (ORDER BY nb_offres DESC
                            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
         * 100.0 / SUM(nb_offres) OVER () AS pareto_cumul_pct
FROM (SELECT industry_name, COUNT(DISTINCT job_id) AS nb_offres
      FROM v_silver WHERE is_junior_full_time GROUP BY industry_name)""", language="sql")
        st.markdown("**Tendance hebdomadaire** — `/lakehouse/gold/junior_ft_weekly_trend`")
        st.code("""SELECT semaine, nb_offres_juniors_ft,
       LAG(nb_offres_juniors_ft, 1) OVER (ORDER BY semaine) AS semaine_precedente,
       AVG(nb_offres_juniors_ft) OVER (ORDER BY semaine
                                       ROWS BETWEEN 2 PRECEDING AND CURRENT ROW) AS moyenne_glissante_3s
FROM weekly""", language="sql")
    with t_stats:
        st.markdown("""
**Médiane et IQR plutôt que moyenne** (J3) — distributions asymétriques à droite :

| Variable | Skewness | Moyenne | Médiane |
|---|---|---|---|
| Offres juniors par État (51) | 2,07 | 546 | 344 |
| Offres juniors par secteur (286) | 8,89 | 124 | 11 |
| Salaire annuel junior (7 197 offres) | 2,54 | 67 594 $ | 55 110 $ |

Les salaires ne sont connus que pour ≈ 24 % des offres juniors : les médianes sectorielles se lisent avec prudence.

**Tests d'hypothèses** (J4, `scipy.stats`)
- *Kruskal-Wallis* — salaire junior entre les 5 premiers secteurs : H = 373,3, p ≈ 1,6·10⁻⁷⁹, ε² = 0,13 → différences significatives et d'ampleur modérée.
- *χ² d'indépendance* — part d'Entry level parmi le temps plein selon la région de recensement : χ² = 142,6, p ≈ 10⁻³⁰, V de Cramér = 0,04 → dépendance significative mais **très faible** (Midwest 34 %, Northeast 29 %).

**Segmentation K-Means** (J4) — 51 États décrits par 5 variables (volume junior, part des juniors, salaire médian,
nombre de secteurs, télétravail) ; `log1p` sur les volumes puis `StandardScaler`, k = 4, segments nommés d'après leurs médianes.
""")
    with t_arch:
        st.markdown("""
**Architecture Médaillon sur HDFS** — 1 NameNode + 3 DataNodes, blocs de 16 Mo, réplication 2.
- **Bronze** : CSV bruts → Delta, lecture `multiLine` (les descriptions contiennent des retours à la ligne : 123 849 offres, et non 1,84 M de lignes cassées).
- **Silver** : nettoyage, typage, jointures `BroadcastHashJoin` (entreprises, salaires, compétences, secteurs, États), contrôles de cardinalité.
- **Gold** : agrégats SQL ci-dessous, seule source lue par ce dashboard.
""")
        try:
            st.dataframe(delta_details(), hide_index=True, width="stretch", column_config={
                "Taille (Ko)": st.column_config.NumberColumn(format="%.1f"),
                "Dernière écriture": st.column_config.DatetimeColumn(format="DD/MM/YYYY HH:mm"),
            })
            st.caption("Lu en direct : DESCRIBE DETAIL / DESCRIBE HISTORY sur chaque table Delta de /lakehouse/gold/.")
        except Exception as exc:
            st.info(f"Détails Delta indisponibles ({exc.__class__.__name__}).")


nav = st.navigation(
    [st.Page(page_overview, title="Vue d'ensemble", icon=":material/map:", default=True),
     st.Page(page_method, title="Méthodologie", icon=":material/menu_book:")],
    position="top",
)
nav.run()
